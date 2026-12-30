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
package org.apache.seatunnel.e2e.connector.cloudbeds;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.cloudbeds.CloudbedsRecoveryProbe;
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
 * Verifies native Cloudbeds hospitality and posted Accounting reads through Java 11 Zeta.
 *
 * <p>Independent literal HTTPS fixtures validate each route, bearer credential, property and
 * continuation before committed full rows are compared as a multiset. No production resource table
 * is used to build fixtures.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CloudbedsIT extends TestSuiteBase {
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
        trust = identity("trusted", CloudbedsPeer.HOST);
        wrongTrust = identity("untrusted", CloudbedsPeer.HOST);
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

    private static final String PROPERTY = "200934";
    private static final String SECOND_PROPERTY = "200935";
    private static final String START = "2026-11-01T00:00:00Z";
    private static final String END = "2026-11-02T00:00:00Z";
    private static final String BLOCK_START = "2026-11-01";
    private static final String BLOCK_END = "2026-11-15";

    @Test
    void exportsAllSixNativeShapesAndKeepsTheTwoCredentialsOnTheirOwnApis() throws Exception {
        Settings s =
                new Settings(
                        "all-apis",
                        "guests",
                        "hotels",
                        "rooms",
                        "reservations",
                        "packages",
                        "transactions");
        String guest = object("\"guestID\":\"g\",\"isAnonymized\":true,\"guestName\":null");
        String hotel = object("\"propertyID\":\"" + PROPERTY + "\",\"propertyName\":\"测试酒店\"");
        String blocks = roomPage(PROPERTY, block("b"));
        String reservation = reservation(PROPERTY, "r");
        String item = item("i");
        String transaction = transaction(PROPERTY, "tx", START, "-314.159265358979323846", 3);
        program(
                s.name,
                List.of(
                        guestNumber(PROPERTY, 1, 20, 1, "g", guest),
                        numbered("getHotels", PROPERTY, 1, 20, 1, hotel),
                        rooms(PROPERTY, 1, 20, 1, 1, blocks),
                        numbered("getReservations", PROPERTY, 1, 20, 1, reservation),
                        items(PROPERTY, item),
                        accounting(PROPERTY, START, END, 100, null, txPage(null, transaction))));
        success(run(s));
        consumed(s.name, 6);
        assertRows(
                s.name,
                List.of(
                        expected("guests", "g", PROPERTY, 1, guest),
                        expected("hotels", PROPERTY, PROPERTY, 1, hotel),
                        expected("rooms", PROPERTY, PROPERTY, 1, blocks),
                        expected("reservations", "r", PROPERTY, 1, reservation),
                        expected("packages", "i", PROPERTY, 1, item),
                        expected("transactions", "tx", PROPERTY, 1, transaction)));
    }

    @Test
    void usesTheLegacyKeyDefaultScopeWhenNoPropertyIdsOrAccountingTokenAreConfigured()
            throws Exception {
        Settings s = new Settings("default-pms", "hotels", "reservations", "packages");
        s.config = "/cloudbeds-legacy.conf";
        s.properties = new String[0];
        String hotel = object("\"propertyID\":\"" + PROPERTY + "\"");
        String reservation = reservation(SECOND_PROPERTY, "r");
        String item = item("i");
        program(
                s.name,
                List.of(
                        numbered("getHotels", null, 1, 20, 1, hotel),
                        numbered("getReservations", null, 1, 20, 1, reservation),
                        items(null, item)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("hotels", PROPERTY, PROPERTY, 1, hotel),
                        expected("reservations", "r", SECOND_PROPERTY, 1, reservation),
                        expected("packages", "i", null, 1, item)));
    }

    @Test
    void preservesTheGuestDictionaryKeyAndCompletesANonFullNumberedPage() throws Exception {
        Settings s = new Settings("guest-native-dictionary", "guests");
        s.pageSize = 2;
        String g1 = object("\"guestID\":\"g1\",\"guestName\":\"Synthetic One\"");
        String g2 = object("\"guestName\":null,\"isAnonymized\":true");
        String g3 = object("\"guestID\":\"g3\",\"note\":\"guest外部字段\"");
        program(
                s.name,
                List.of(
                        guestNumber(PROPERTY, 1, 2, 3, "g1", g1, "g2", g2),
                        guestNumber(PROPERTY, 2, 2, 3, "g3", g3)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(
                        expected("guests", "g1", PROPERTY, 1, g1),
                        expected("guests", "g2", PROPERTY, 1, g2),
                        expected("guests", "g3", PROPERTY, 2, g3)));
    }

    @Test
    void followsOptionalGuestCursorAcrossEmptyAndShortPagesWithoutInventingPageNumber()
            throws Exception {
        Settings s = new Settings("guest-token", "guests");
        s.guestCursor = true;
        String row = object("\"guestID\":\"g\",\"guestName\":null");
        program(
                s.name,
                List.of(
                        guestCursor("start", "page/+=& value"),
                        guestCursor("page/+=& value", "another-page", "g", row),
                        guestCursor("another-page", null)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("guests", "g", PROPERTY, 2, row)));
    }

    @Test
    void rejectsGuestArraysMismatchedGuestIdsAndUnknownCursorAvailability() throws Exception {
        Settings badShape = new Settings("guest-array", "guests");
        fails(
                badShape,
                List.of(
                        legacy(
                                "getGuestList",
                                PROPERTY,
                                "propertyIDs=" + PROPERTY + "&pageSize=20&pageNumber=1",
                                "{\"success\":true,\"count\":0,\"total\":0,\"data\":[]}")),
                "native response shape");
        Settings badId = new Settings("guest-key-mismatch", "guests");
        fails(
                badId,
                List.of(guestNumber(PROPERTY, 1, 20, 1, "wrong", object("\"guestID\":\"actual\""))),
                "dict key");
        Settings unavailable = new Settings("guest-feature-unavailable", "guests");
        unavailable.guestCursor = true;
        ObjectNode response =
                legacy(
                        "getGuestList",
                        PROPERTY,
                        "propertyIDs=" + PROPERTY + "&pageSize=20&pageToken=start",
                        "{\"success\":true,\"count\":0,\"data\":{}}");
        fails(unavailable, List.of(response), "nextPageToken");
    }

    @Test
    void keepsPropertyRoomPagesIntactAndUsesBothCalendarBounds() throws Exception {
        Settings s = new Settings("nested-room-blocks", "rooms");
        s.pageSize = 1;
        String first = roomPage(PROPERTY, block("block-1"));
        String second = roomPage(PROPERTY, block("block-2"));
        program(
                s.name,
                List.of(rooms(PROPERTY, 1, 1, 2, 1, first), rooms(PROPERTY, 2, 1, 2, 1, second)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(
                        expected("rooms", PROPERTY, PROPERTY, 1, first),
                        expected("rooms", PROPERTY, PROPERTY, 2, second)));
        Settings empty = new Settings("no-room-blocks", "rooms");
        String none = roomPage(PROPERTY);
        program(empty.name, List.of(rooms(PROPERTY, 1, 20, 0, 0, none)));
        success(run(empty));
        consumed(empty.name, 1);
        assertRows(empty.name, List.of(expected("rooms", PROPERTY, PROPERTY, 1, none)));
    }

    @Test
    void resetsNumberedPositionsForTheNextPropertyAndKeepsCanceledReservations() throws Exception {
        Settings s = new Settings("reservation-properties", "reservations");
        s.properties = new String[] {PROPERTY, SECOND_PROPERTY};
        s.pageSize = 1;
        String a = reservation(PROPERTY, "a"), b = reservation(PROPERTY, "b");
        String c = reservation(SECOND_PROPERTY, "c");
        program(
                s.name,
                List.of(
                        numbered("getReservations", PROPERTY, 1, 1, 2, a),
                        numbered("getReservations", PROPERTY, 2, 1, 2, b),
                        numbered("getReservations", SECOND_PROPERTY, 1, 1, 1, c)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("reservations", "a", PROPERTY, 1, a),
                        expected("reservations", "b", PROPERTY, 2, b),
                        expected("reservations", "c", SECOND_PROPERTY, 1, c)));
    }

    @Test
    void readsAllItemsWithoutPaginationOrTruncatingThemToTheLegacyPageSize() throws Exception {
        Settings s = new Settings("unpaged-items", "packages");
        s.pageSize = 1;
        String a = item("a"), b = item("b"), c = item("c");
        program(s.name, List.of(items(PROPERTY, a, b, c)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name,
                List.of(
                        expected("packages", "a", PROPERTY, 1, a),
                        expected("packages", "b", PROPERTY, 1, b),
                        expected("packages", "c", PROPERTY, 1, c)));
    }

    @Test
    void normalizesThePostedSearchWindowAndPreservesEachMonetaryEvent() throws Exception {
        Settings s = new Settings("posted-accounting", "transactions");
        s.config = "/cloudbeds-accounting.conf";
        s.start = "2026-11-01T02:00:00+02:00";
        s.end = "2026-11-02T02:00:00+02:00";
        String debit = transaction(PROPERTY, "tx1", START, "-9223372036854775808", 0);
        String credit = transaction(PROPERTY, "tx2", START, "123456789012345678.123456789", 3);
        String last = transaction(PROPERTY, "tx3", "2026-11-01T23:59:59.999999999Z", "0", 9);
        program(
                s.name,
                List.of(
                        accounting(PROPERTY, START, END, 100, null, txPage("opaque/+= value")),
                        accounting(
                                PROPERTY,
                                START,
                                END,
                                100,
                                "opaque/+= value",
                                txPage("next", debit, credit)),
                        accounting(PROPERTY, START, END, 100, "next", txPage(null, last))));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("transactions", "tx1", PROPERTY, 2, debit),
                        expected("transactions", "tx2", PROPERTY, 2, credit),
                        expected("transactions", "tx3", PROPERTY, 3, last)));
    }

    @Test
    void acceptsTheMaximumDocumentedAccountingLimitAndMissingTerminalToken() throws Exception {
        Settings s = new Settings("maximum-limit", "transactions");
        s.transactionLimit = 1100;
        String row = transaction(PROPERTY, "t", START, "1000.00000", 5);
        program(
                s.name,
                List.of(
                        accounting(
                                PROPERTY,
                                START,
                                END,
                                1100,
                                null,
                                "{\"transactions\":[" + row + "]}")));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("transactions", "t", PROPERTY, 1, row)));
    }

    @Test
    void resetsTheOpaqueAccountingCursorForEachExplicitProperty() throws Exception {
        Settings s = new Settings("posted-per-property", "transactions");
        s.properties = new String[] {PROPERTY, SECOND_PROPERTY};
        String a = transaction(PROPERTY, "a", START, "10", 2);
        String b = transaction(SECOND_PROPERTY, "b", START, "-300", 2);
        program(
                s.name,
                List.of(
                        accounting(PROPERTY, START, END, 100, null, txPage("property-a", a)),
                        accounting(PROPERTY, START, END, 100, "property-a", txPage(null)),
                        accounting(SECOND_PROPERTY, START, END, 100, null, txPage(null, b))));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("transactions", "a", PROPERTY, 1, a),
                        expected("transactions", "b", SECOND_PROPERTY, 1, b)));
    }

    @Test
    void rejectsWrongPropertyAndOutOfWindowTransactionsBeforeAnyPageRows() throws Exception {
        for (String time : List.of("2026-10-31T23:59:59.999999999Z", END, "not-an-offset")) {
            Settings s =
                    new Settings(
                            "accounting-out-of-window-" + Integer.toUnsignedString(time.hashCode()),
                            "transactions");
            fails(
                    s,
                    List.of(
                            accounting(
                                    PROPERTY,
                                    START,
                                    END,
                                    100,
                                    null,
                                    txPage(null, transaction(PROPERTY, "t", time, "1", 2)))),
                    "selected window");
            assertRows(s.name, List.of());
        }
        Settings wrong = new Settings("accounting-other-property", "transactions");
        fails(
                wrong,
                List.of(
                        accounting(
                                PROPERTY,
                                START,
                                END,
                                100,
                                null,
                                txPage(null, transaction(SECOND_PROPERTY, "t", START, "1", 2)))),
                "record property");
        Settings legacy = new Settings("legacy-other-property", "reservations");
        fails(
                legacy,
                List.of(
                        numbered(
                                "getReservations",
                                PROPERTY,
                                1,
                                20,
                                1,
                                reservation(SECOND_PROPERTY, "r"))),
                "record property");
    }

    @Test
    void rejectsCyclicGuestAndAccountingTokensAndCapsIncompleteContinuations() throws Exception {
        Settings cursor = new Settings("repeat-guest-cursor", "guests");
        cursor.guestCursor = true;
        fails(
                cursor,
                List.of(guestCursor("start", "repeat"), guestCursor("repeat", "repeat")),
                "pagination token repeated");
        Settings cycle = new Settings("repeat-posted-cursor", "transactions");
        fails(
                cycle,
                List.of(
                        accounting(PROPERTY, START, END, 100, null, txPage("repeat")),
                        accounting(PROPERTY, START, END, 100, "repeat", txPage("repeat"))),
                "pagination token repeated");
        Settings bad = new Settings("invalid-posted-cursor", "transactions");
        fails(
                bad,
                List.of(
                        accounting(
                                PROPERTY,
                                START,
                                END,
                                100,
                                null,
                                "{\"transactions\":[],\"nextPageToken\":123}")),
                "nextPageToken");
        Settings budget = new Settings("cursor-budget", "transactions");
        budget.requests = 1;
        fails(
                budget,
                List.of(accounting(PROPERTY, START, END, 100, null, txPage("next"))),
                "max_requests");
    }

    @Test
    void rejectsWrongCountsDriftingTotalsAndDuplicateNativeIdentities() throws Exception {
        String row = reservation(PROPERTY, "r");
        Settings count = new Settings("page-count", "reservations");
        fails(
                count,
                List.of(
                        legacy(
                                "getReservations",
                                PROPERTY,
                                "propertyID=" + PROPERTY + "&pageSize=20&pageNumber=1",
                                complete(array(row), 2, 2))),
                "count does not match");
        Settings total = new Settings("page-total-drift", "reservations");
        fails(
                total,
                List.of(
                        numbered("getReservations", PROPERTY, 1, 20, 2, row),
                        numbered(
                                "getReservations",
                                PROPERTY,
                                2,
                                20,
                                3,
                                reservation(PROPERTY, "r2"))),
                "numbered page total");
        Settings early = new Settings("premature-empty", "reservations");
        fails(
                early,
                List.of(numbered("getReservations", PROPERTY, 1, 20, 1)),
                "premature empty page");
        Settings duplicate = new Settings("duplicate-block", "rooms");
        String repeated = roomPage(PROPERTY, block("repeat"));
        fails(
                duplicate,
                List.of(
                        rooms(PROPERTY, 1, 20, 2, 1, repeated),
                        rooms(PROPERTY, 2, 20, 2, 1, repeated)),
                "identity repeated");
    }

    @Test
    void retriesOnlyTheSameDocumentedAccountingReadBodyAfterTransientFailures() throws Exception {
        Settings s = new Settings("posted-read-retry", "transactions");
        s.attempts = 3;
        String row = transaction(PROPERTY, "r", START, "-2.34", 2);
        program(
                s.name,
                List.of(
                        accounting(PROPERTY, START, END, 100, null, txPage(null, row))
                                .put("mode", "truncated"),
                        accounting(PROPERTY, START, END, 100, null, "{}")
                                .put("status", 503)
                                .put("Retry-After", "0"),
                        accounting(PROPERTY, START, END, 100, null, txPage(null, row))));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("transactions", "r", PROPERTY, 1, row)));
    }

    @Test
    void treatsDeniedApisAndLegacySuccessFalseAsFailuresWithoutPrintingTheirBodies()
            throws Exception {
        for (int code : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("accounting-denied-" + code, "transactions");
            s.attempts = 4;
            fails(
                    s,
                    List.of(
                            accounting(
                                            PROPERTY,
                                            START,
                                            END,
                                            100,
                                            null,
                                            "{\"message\":\"private-provider-message\"}")
                                    .put("status", code)),
                    "HTTP " + code);
        }
        Settings failure = new Settings("legacy-failure", "packages");
        failure.attempts = 4;
        fails(
                failure,
                List.of(
                        legacy(
                                "getItems",
                                PROPERTY,
                                "propertyID=" + PROPERTY,
                                "{\"success\":false,\"data\":[],\"message\":\"private-provider-message\"}")),
                "did not confirm success");
    }

    @Test
    void honorsTheRetryAfterDelayAndBoundsReadRetriesWithinThePageDeadline() throws Exception {
        Settings s = new Settings("legacy-retry", "packages");
        s.attempts = 2;
        String row = item("it");
        program(
                s.name,
                List.of(
                        items(PROPERTY).put("status", 429).put("Retry-After", "2"),
                        items(PROPERTY, row)));
        success(run(s));
        consumed(s.name, 2);
        List<String> times = engine.lines(s.name + ".times");
        assertTrue(
                Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= 2000,
                times.toString());
        assertRows(s.name, List.of(expected("packages", "it", PROPERTY, 1, row)));
        Settings impossible = new Settings("retry-deadline", "packages");
        impossible.timeout = 3000;
        impossible.attempts = 4;
        fails(
                impossible,
                List.of(items(PROPERTY).put("status", 429).put("Retry-After", "3600")),
                "delay exceeds");
    }

    @Test
    void validatesRequiredCredentialsPropertySelectorsAndBothTimeWindowsBeforeNetworkUse()
            throws Exception {
        Settings noProperty = new Settings("accounting-property-required", "transactions");
        noProperty.properties = new String[0];
        fails(noProperty, List.of(), "property_ids");
        Settings duplicate = new Settings("property-duplicates", "packages");
        duplicate.properties = new String[] {PROPERTY, PROPERTY};
        fails(duplicate, List.of(), "property_ids");
        Settings malformed = new Settings("bad-property", "transactions");
        malformed.properties = new String[] {"9223372036854775808"};
        fails(malformed, List.of(), "property_ids");
        Settings txWindow = new Settings("empty-accounting-window", "transactions");
        txWindow.start = END;
        fails(txWindow, List.of(), "accounting time window");
        Settings blockWindow = new Settings("wide-block-window", "rooms");
        blockWindow.roomEnd = "2026-12-06";
        fails(blockWindow, List.of(), "35 calendar");
        Settings zone = new Settings("missing-transaction-offset", "transactions");
        zone.start = "2026-11-01T00:00:00";
        fails(zone, List.of(), "UTC offset");
        Settings wrongAuth = new Settings("missing-accounting-key", "transactions");
        wrongAuth.config = "/cloudbeds-legacy.conf";
        fails(wrongAuth, List.of(), "bearer credential");
        Settings legacy = new Settings("missing-legacy-key", "packages");
        legacy.config = "/cloudbeds-accounting.conf";
        fails(legacy, List.of(), "bearer credential");
    }

    @Test
    void validatesTlsAndDoesNotForwardEitherBearerCredentialOnRedirects() throws Exception {
        Settings ca = new Settings("wrong-ca", "packages");
        ca.certificate = wrongTrust;
        fails(ca, List.of(), "TLS certificate");
        selectIdentity("wrong-name");
        Settings san = new Settings("wrong-san", "transactions");
        san.certificate = wrongNameTrust;
        fails(san, List.of(), "TLS certificate");
        selectIdentity("trusted");
        Settings pms = new Settings("pms-redirect", "packages");
        fails(pms, List.of(items(PROPERTY).put("status", 302).put("mode", "redirect")), "HTTP 302");
        Settings accounting = new Settings("accounting-redirect", "transactions");
        fails(
                accounting,
                List.of(
                        accounting(PROPERTY, START, END, 100, null, "{}")
                                .put("status", 307)
                                .put("mode", "redirect")),
                "HTTP 307");
    }

    @Test
    void acceptsNegotiatedGzipAndRejectsOversizedInvalidEncodedAndJsonResponses() throws Exception {
        Settings gzip = new Settings("gzip-items", "packages");
        String row = item("it");
        program(gzip.name, List.of(items(PROPERTY, row).put("mode", "gzip")));
        success(run(gzip));
        consumed(gzip.name, 1);
        assertRows(gzip.name, List.of(expected("packages", "it", PROPERTY, 1, row)));
        Settings size = new Settings("decoded-budget", "packages");
        size.bytes = 1024;
        fails(
                size,
                List.of(
                        items(
                                        PROPERTY,
                                        "{\"itemID\":\"large\",\"detail\":\""
                                                + "X".repeat(2048)
                                                + "\"}")
                                .put("mode", "gzip")),
                "max_response_bytes");
        fails(
                new Settings("unsupported-compression", "packages"),
                List.of(items(PROPERTY).put("encoding", "br")),
                "compression");
        fails(
                new Settings("bad-content-type", "packages"),
                List.of(items(PROPERTY).put("mime", "text/plain")),
                "Content-Type");
        fails(
                new Settings("invalid-utf8", "packages"),
                List.of(
                        items(PROPERTY)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "invalid UTF-8");
        fails(
                new Settings("trailing-json", "packages"),
                List.of(items(PROPERTY).put("response", "{\"success\":true,\"data\":[]} null")),
                "invalid UTF-8 JSON");
        fails(
                new Settings("duplicate-body-field", "packages"),
                List.of(
                        items(PROPERTY)
                                .put(
                                        "response",
                                        "{\"success\":true,\"success\":true,\"data\":[]}")),
                "invalid UTF-8 JSON");
    }

    @Test
    void enforcesTheDeadlineDuringAContinuousProviderTrickle() throws Exception {
        Settings s = new Settings("body-deadline", "transactions");
        s.timeout = 2300;
        s.attempts = 2;
        fails(
                s,
                List.of(
                        accounting(PROPERTY, START, END, 100, null, txPage(null))
                                .put("mode", "trickle")),
                "deadline");
        Awaitility.await()
                .atMost(8, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        assertRows(s.name, List.of());
    }

    @Test
    void cancelsARealAccountingSearchAndClosesItsSocketWithoutPublishingThePartialBody()
            throws Exception {
        Settings s = new Settings("cancel-accounting", "transactions");
        program(
                s.name,
                List.of(
                        accounting(
                                        PROPERTY,
                                        START,
                                        END,
                                        100,
                                        null,
                                        txPage(null, transaction(PROPERTY, "t", START, "1", 2)))
                                .put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.config, id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(8, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
        } finally {
            if (!running.isDone()) {
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        assertRows(s.name, List.of());
    }

    @Test
    void restoresTheNextNumberedPageWithoutRepeatingTheCommittedPage() throws Exception {
        Settings s = new Settings("legacy-page-savepoint", "reservations");
        String first = reservation(PROPERTY, "r1"), second = reservation(PROPERTY, "r2");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                numbered("getReservations", PROPERTY, 1, 20, 2, first),
                                numbered("getReservations", PROPERTY, 2, 20, 2, second)
                                        .put("mode", "partial")));
        program(
                "legacy-page-restored",
                List.of(numbered("getReservations", PROPERTY, 2, 20, 2, second)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("legacy-page-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("reservations", "r1", PROPERTY, 1, first),
                        expected("reservations", "r2", PROPERTY, 2, second)));
    }

    @Test
    void restoresTheNextPropertyWithoutReopeningThePriorProperty() throws Exception {
        Settings s = new Settings("property-savepoint", "packages");
        s.properties = new String[] {PROPERTY, SECOND_PROPERTY};
        String first = item("p1"), second = item("p2");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                items(PROPERTY, first),
                                items(SECOND_PROPERTY, second).put("mode", "partial")));
        program("property-restored", List.of(items(SECOND_PROPERTY, second)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("property-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("packages", "p1", PROPERTY, 1, first),
                        expected("packages", "p2", SECOND_PROPERTY, 1, second)));
    }

    @Test
    void restoresTheAccountingCursorWithItsOriginalSearchFilters() throws Exception {
        Settings s = new Settings("accounting-savepoint", "transactions");
        String first = transaction(PROPERTY, "first", START, "19.99", 2);
        String second = transaction(PROPERTY, "second", START, "-19.99", 2);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                accounting(
                                        PROPERTY,
                                        START,
                                        END,
                                        100,
                                        null,
                                        txPage("cursor +/", first)),
                                accounting(
                                                PROPERTY,
                                                START,
                                                END,
                                                100,
                                                "cursor +/",
                                                txPage(null, second))
                                        .put("mode", "partial")));
        program(
                "accounting-restored",
                List.of(accounting(PROPERTY, START, END, 100, "cursor +/", txPage(null, second))));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("accounting-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("transactions", "first", PROPERTY, 1, first),
                        expected("transactions", "second", PROPERTY, 2, second)));
    }

    @Test
    void restoresATerminalSourceWithoutAnotherRequestOrDuplicateCommittedRows() throws Exception {
        Settings s = new Settings("terminal-savepoint", "packages");
        String row = item("i");
        List<JsonNode> wanted = List.of(expected("packages", "i", PROPERTY, 1, row));
        program(s.name, List.of(items(PROPERTY, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/cloudbeds-terminal.conf", id, s.variables()));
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
                tasks.submit(
                        () -> engine.restoreJob("/cloudbeds-terminal.conf", id, s.variables()));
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
    void retainsThePackagedReaderPrefixAndRejectsChangesInRowsOrEnvelopeMetadata()
            throws Exception {
        List<String> records = new ArrayList<>();
        for (int i = 1; i <= 33; i++) {
            records.add(item("item-" + i));
        }
        for (String mode : List.of("resume", "changed", "changed-envelope")) {
            List<String> replay = new ArrayList<>(records);
            if (mode.equals("changed")) {
                replay.set(0, item("changed"));
            }
            String name = "reader-" + mode;
            ObjectNode second = items(PROPERTY, replay.toArray(new String[0]));
            if (mode.equals("changed-envelope")) {
                second.put(
                        "response",
                        second.path("response")
                                .asText()
                                .replace("\"success\":true", "\"success\":true,\"revision\":2"));
            }
            program(name, List.of(items(PROPERTY, records.toArray(new String[0])), second));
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

    private static String object(String fields) {
        return "{" + fields + EXTRA + "}";
    }

    private static String block(String id) {
        return object(
                "\"roomBlockID\":\""
                        + id
                        + "\",\"roomBlockReason\":\"Synthetic\","
                        + "\"startDate\":\"2026-11-01\",\"endDate\":\"2026-11-03\",\"rooms\":[{\"roomID\":\"rm-a\"}]");
    }

    private static String roomPage(String property, String... blocks) {
        return object("\"propertyID\":\"" + property + "\",\"roomBlocks\":" + array(blocks));
    }

    private static String reservation(String property, String id) {
        return object(
                "\"propertyID\":\""
                        + property
                        + "\",\"reservationID\":\""
                        + id
                        + "\",\"status\":\"canceled\",\"dateModified\":\"2026-11-01 08:21:45\","
                        + "\"rooms\":[{\"roomName\":\"Test Room\"}],\"guestList\":{\"g\":null}");
    }

    private static String item(String id) {
        return object(
                "\"itemID\":\""
                        + id
                        + "\",\"price\":12345.0123456789,"
                        + "\"taxes\":[{\"amount\":0.00345}],\"fees\":[null]");
    }

    private static String transaction(
            String property, String id, String time, String amount, int scale) {
        return object(
                "\"id\":\""
                        + id
                        + "\",\"propertyId\":\""
                        + property
                        + "\",\"transactionDatetime\":\""
                        + time
                        + "\",\"amount\":"
                        + amount
                        + ",\"currencyScale\":"
                        + scale
                        + ",\"currency\":\"JPY\",\"originId\":\"same-business-event\","
                        + "\"parentId\":null,\"transactionDatetimePropertyTime\":\"2026-11-01T09:00:00+09:00\"");
    }

    private static String txPage(String cursor, String... records) {
        return "{\"transactions\":"
                + array(records)
                + ",\"nextPageToken\":"
                + jsonText(cursor)
                + "}";
    }

    private static String jsonText(String value) {
        return value == null ? "null" : JSON.getNodeFactory().textNode(value).toString();
    }

    private static String complete(String data, int count, long total) {
        return "{\"success\":true,\"count\":"
                + count
                + ",\"total\":"
                + total
                + ",\"data\":"
                + data
                + "}";
    }

    private static String dictionary(String... idsAndRows) {
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < idsAndRows.length; i += 2) {
            keys.add(jsonText(idsAndRows[i]) + ":" + idsAndRows[i + 1]);
        }
        return "{" + String.join(",", keys) + "}";
    }

    private static ObjectNode guestNumber(
            String property, int page, int size, long total, String... idsAndRows) {
        return legacy(
                "getGuestList",
                property,
                "propertyIDs=" + property + "&" + dimensions(page, size),
                complete(dictionary(idsAndRows), idsAndRows.length / 2, total));
    }

    private static ObjectNode guestCursor(String cursor, String next, String... idsAndRows) {
        return legacy(
                "getGuestList",
                PROPERTY,
                "propertyIDs="
                        + PROPERTY
                        + "&pageSize=20&pageToken="
                        + URLEncoder.encode(cursor, StandardCharsets.UTF_8),
                "{\"success\":true,\"data\":"
                        + dictionary(idsAndRows)
                        + ",\"count\":"
                        + idsAndRows.length / 2
                        + ",\"nextPageToken\":"
                        + jsonText(next)
                        + "}");
    }

    private static ObjectNode numbered(
            String route, String property, int page, int size, long total, String... rows) {
        String propertyKey = route.equals("getHotels") ? "propertyIDs=" : "propertyID=";
        return legacy(
                route,
                property,
                (property == null ? "" : propertyKey + property + "&") + dimensions(page, size),
                complete(array(rows), rows.length, total));
    }

    private static ObjectNode rooms(
            String property, int page, int size, long total, int count, String row) {
        return legacy(
                "getRoomBlocks",
                property,
                "propertyID="
                        + property
                        + "&startDate="
                        + BLOCK_START
                        + "&endDate="
                        + BLOCK_END
                        + "&"
                        + dimensions(page, size),
                complete(row, count, total));
    }

    private static ObjectNode items(String property, String... rows) {
        return legacy(
                "getItems",
                property,
                property == null ? "" : "propertyID=" + property,
                "{\"success\":true,\"data\":" + array(rows) + "}");
    }

    private static String dimensions(int page, int size) {
        return "pageSize=" + size + "&pageNumber=" + page;
    }

    private static ObjectNode legacy(String route, String property, String query, String contents) {
        ObjectNode step = get("/api/v1.2/" + route, contents).put("query", query);
        if (property != null) {
            step.put("property", property);
        }
        return step;
    }

    private static ObjectNode accounting(
            String property, String from, String through, int limit, String cursor, String contents)
            throws IOException {
        String body =
                "{\"filters\":{\"and\":["
                        + "{\"field\":\"transaction_datetime\",\"operator\":\"greater_than_or_equal\",\"value\":"
                        + jsonText(from)
                        + "},"
                        + "{\"field\":\"transaction_datetime\",\"operator\":\"less_than\",\"value\":"
                        + jsonText(through)
                        + "}]},"
                        + "\"sort\":[{\"field\":\"transaction_datetime\",\"direction\":\"asc\"},{\"field\":\"id\",\"direction\":\"asc\"}],"
                        + "\"limit\":"
                        + limit
                        + (cursor == null ? "" : ",\"pageToken\":" + jsonText(cursor))
                        + "}";
        ObjectNode step =
                get("/accounting/v1.0/transactions", contents)
                        .put("method", "POST")
                        .put("property", property);
        step.set("body", JSON.readTree(body));
        return step;
    }

    private static String array(String... records) {
        return "[" + String.join(",", records) + "]";
    }

    private static ObjectNode get(String path, String response) {
        return JSON.createObjectNode().put("path", path).put("query", "").put("response", response);
    }

    private static JsonNode expected(
            String resource, String id, String property, int page, String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("record_id", id)
                        .put("property_id", property)
                        .put("page", page);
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
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(CloudbedsPeer.PMS_KEY), "PMS key leaked");
        assertFalse(output.contains(CloudbedsPeer.ACCOUNTING_TOKEN), "Accounting token leaked");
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
                                CloudbedsPeer.PASSWORD,
                                "-keypass",
                                CloudbedsPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CloudbedsPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/cloudbeds-peer/" + name + ".pem";
    }

    /**
     * Configures only synthetic tenant scopes and bounded reads for one real engine job.
     *
     * <p>Dedicated single-API fixtures omit the other credential and its window altogether.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String accessKey = CloudbedsPeer.PMS_KEY, token = CloudbedsPeer.ACCOUNTING_TOKEN;
        String certificate = trust;
        String[] properties = {PROPERTY};
        String roomStart = BLOCK_START, roomEnd = BLOCK_END;
        String start = START, end = END;
        boolean guestCursor;
        int requests = 10000, pageSize = 20, transactionLimit = 100;
        int attempts = 1, timeout = 60000, bytes = 8388608, interval;
        String config = "/cloudbeds.conf";

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            ArrayNode selection = JSON.createArrayNode(), propertyList = JSON.createArrayNode();
            for (String resource : resources) {
                selection.add(resource);
            }
            for (String property : properties) {
                propertyList.add(property);
            }
            return new String[] {
                "api.output=" + name,
                "api.resources=" + selection,
                "api.properties=" + propertyList,
                "api.legacy_key=" + accessKey,
                "api.accounting_token=" + token,
                "api.certificate=" + certificate,
                "api.requests=" + requests,
                "api.page_size=" + pageSize,
                "api.transaction_limit=" + transactionLimit,
                "api.attempts=" + attempts,
                "api.timeout=" + timeout,
                "api.interval=" + interval,
                "api.bytes=" + bytes,
                "api.cursor=" + guestCursor,
                "api.room_start=" + roomStart,
                "api.room_end=" + roomEnd,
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
        private static final String PEER = "/tmp/cloudbeds-peer";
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
            container.withExtraHost(CloudbedsPeer.HOST, "127.0.0.1");
            container.withExtraHost("cloudbeds-trap.invalid", "127.0.0.1");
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
                stage(container, CloudbedsPeer.class);
                stage(container, CloudbedsRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Cloudbeds fixture", failure);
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
                    CloudbedsPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/cloudbeds.conf",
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
                    CloudbedsRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/cloudbeds-" + name;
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
