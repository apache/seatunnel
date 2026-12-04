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
package org.apache.seatunnel.e2e.connector.drift;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.drift.DriftRecoveryProbe;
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
 * Verifies native Drift resource scans through the real Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, native keyset traversal and half-open
 * update windows and fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DriftIT extends TestSuiteBase {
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
        trust = identity("trusted", DriftPeer.MODERN_HOST + ",dns:" + DriftPeer.HOST);
        wrongTrust = identity("untrusted", DriftPeer.MODERN_HOST + ",dns:" + DriftPeer.HOST);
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

    private static final String EMAIL = "lead+tag@example.invalid";
    private static final String EXTRA =
            ",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\",\"url\":\"https://drift-trap.invalid/private\"";

    @Test
    void readsAllFiveResourcesAcrossBothOriginsIncludingConversationScopedMessages()
            throws Exception {
        Settings s = new Settings("all-five");
        s.resources = null;
        String a = account("account-a", 7, EXTRA),
                b = account("account-b", 7, EXTRA),
                c = entity("9007199254740993", EXTRA),
                d = entity("9223372036854775807", EXTRA),
                user = entity("8", EXTRA),
                contact = entity("9", ",\"email\":\"" + EMAIL + "\"" + EXTRA),
                message = entity("10", ",\"conversationId\":9007199254740993" + EXTRA);
        program(
                s.name,
                List.of(
                        accounts(null, null, 10, a, b),
                        conversations(null, null, 25, c, d),
                        users(user),
                        contacts(EMAIL, null, null, contact),
                        conversations(null, null, 25, c, d),
                        messages("9007199254740993", null, null, message),
                        messages("9223372036854775807", null, null)));
        success(run(s));
        consumed(s.name, 7);
        assertRows(
                s.name,
                List.of(
                        expected("accounts", null, a),
                        expected("accounts", null, b),
                        expected("conversations", null, c),
                        expected("conversations", null, d),
                        expected("users", null, user),
                        expected("contacts", null, contact),
                        expected("messages", 9007199254740993L, message)));
    }

    @Test
    void followsNativeAccountIndexWithoutUsingDuplicatedOwnerIdsOrInformationalTotals()
            throws Exception {
        Settings s = new Settings("account-pages");
        String a = account("ac +/= 数据", 5, EXTRA), b = account("ac-second", 5, EXTRA);
        ObjectNode first = accounts(null, "/accounts?index=10&size=10", 10, a);
        first.put(
                "response",
                first.path("response")
                        .asText()
                        .replace("\"accounts\":", "\"total\":0,\"accounts\":"));
        program(s.name, List.of(first, accounts("10", null, 10, b)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("accounts", null, a), expected("accounts", null, b)));
    }

    @Test
    void advancesEmptyAccountPagesAndUsesTheExactNativeMaximumSize() throws Exception {
        Settings s = new Settings("account-empty-next");
        s.accountSize = 65;
        String a = account("last", 1, EXTRA);
        program(
                s.name,
                List.of(
                        accounts(null, "/accounts?index=65&size=65", 65),
                        accounts("65", null, 65, a)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("accounts", null, a)));
        Settings invalid = new Settings("account-size-over");
        invalid.accountSize = 66;
        fails(invalid, List.of(), "account_page_size");
    }

    @Test
    void usesModernConversationInitialLimitAndOpaqueNextTokenWithoutInventedLimitOnLaterPages()
            throws Exception {
        Settings s = new Settings("conversation-pages");
        s.resources = "conversations";
        s.conversationSize = 100;
        String a = entity("9", EXTRA), b = entity("3", EXTRA);
        program(
                s.name,
                List.of(
                        conversations(
                                null,
                                "https://api.drift.com/conversations/list?page_token=page%2B2%2F%3D",
                                100,
                                a),
                        conversations("page+2/=", null, 100, b)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(expected("conversations", null, a), expected("conversations", null, b)));
        Settings invalid = new Settings("conversation-size-over");
        invalid.resources = "conversations";
        invalid.conversationSize = 101;
        fails(invalid, List.of(), "conversation_page_size");
    }

    @Test
    void preservesEmailScopeAcrossNativeRfcLinkPagesAndAcceptsDocumentedSingletonContacts()
            throws Exception {
        Settings s = new Settings("contacts-link");
        s.resources = "contacts";
        String a = entity("1", ",\"email\":\"" + EMAIL + "\"" + EXTRA),
                b = entity("2", ",\"email\":\"" + EMAIL + "\"" + EXTRA);
        program(
                s.name,
                List.of(
                        contacts(
                                EMAIL,
                                null,
                                "<https://driftapi.com/contacts?offset=2>; rel=\"next\"",
                                a),
                        contacts(EMAIL, "2", null, b)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("contacts", null, a), expected("contacts", null, b)));
        Settings singleton = new Settings("contacts-singleton");
        singleton.resources = "contacts";
        program(
                singleton.name,
                List.of(contacts(EMAIL, null, null).put("response", "{\"data\":" + a + "}")));
        success(run(singleton));
        consumed(singleton.name, 1);
        assertRows(singleton.name, List.of(expected("contacts", null, a)));
    }

    @Test
    void walksMessagesThroughAnIndependentHiddenParentScanAndNativeChildTokens() throws Exception {
        Settings s = new Settings("message-pages");
        s.resources = "messages";
        String parent = entity("9007199254740993", EXTRA),
                a = entity("9223372036854775806", EXTRA),
                b = entity("9223372036854775807", ",\"conversationId\":9007199254740993" + EXTRA);
        program(
                s.name,
                List.of(
                        conversations(null, null, 25, parent),
                        messages("9007199254740993", null, "message+/=", a),
                        messages("9007199254740993", "message+/=", null, b)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("messages", 9007199254740993L, a),
                        expected("messages", 9007199254740993L, b)));
    }

    @Test
    void handlesEmptyTerminalResourcesAndNonemptyProviderErrorEnvelopesWithoutRows()
            throws Exception {
        Settings s = new Settings("empty-all");
        s.resources = null;
        program(
                s.name,
                List.of(
                        accounts(null, null, 10),
                        conversations(null, null, 25),
                        users(),
                        contacts(EMAIL, null, null),
                        conversations(null, null, 25)));
        success(run(s));
        consumed(s.name, 5);
        assertRows(s.name, List.of());
        Settings error = new Settings("provider-error");
        error.resources = "users";
        error.retries = 3;
        fails(
                error,
                List.of(
                        users().put(
                                        "response",
                                        "{\"data\":[],\"errors\":[{\"message\":\"private-provider-message\"}]}")),
                "Drift");
    }

    @Test
    void rejectsContinuationOriginPathCredentialsAndQueryInjectionBeforePublishingTheirPages()
            throws Exception {
        String account = account("one", 1, EXTRA);
        String[] next = {
            "https://drift-trap.invalid/accounts?index=10&size=10",
            "http://driftapi.com/accounts?index=10&size=10",
            "https://user:password@driftapi.com/accounts?index=10&size=10",
            "/users/list?index=10&size=10",
            "/accounts?index=10&size=10&token=private-provider-message",
            "/accounts?index=10&index=20&size=10",
            "/accounts?index=-1&size=10"
        };
        for (int i = 0; i < next.length; i++)
            fails(
                    new Settings("unsafe-account-next-" + i),
                    List.of(accounts(null, next[i], 10, account)),
                    "Drift");
        Settings conversation = new Settings("unsafe-modern-next");
        conversation.resources = "conversations";
        fails(
                conversation,
                List.of(
                        conversations(
                                null,
                                "https://driftapi.com/conversations/list?page_token=next",
                                25,
                                entity("1", EXTRA))),
                "Drift");
        Settings contact = new Settings("changed-contact-scope");
        contact.resources = "contacts";
        fails(
                contact,
                List.of(
                        contacts(
                                EMAIL,
                                null,
                                "<https://driftapi.com/contacts?email=other%40example.invalid&offset=2>; rel=\"next\"",
                                entity("1", EXTRA))),
                "Drift");
    }

    @Test
    void rejectsWrongNativeIdentityTypesAndInvalidUnpagedShapesAtomically() throws Exception {
        for (String id : List.of("0", "-1", "1.5", "\"1\"", "9223372036854775808", "null")) {
            Settings s = new Settings("bad-user-id-" + id.replaceAll("[^a-zA-Z0-9]", "x"));
            s.resources = "users";
            fails(s, List.of(users(entity("1", EXTRA), entity(id, EXTRA))), "Drift");
        }
        fails(
                new Settings("missing-account-id"),
                List.of(accounts(null, null, 10, "{\"ownerId\":1}")),
                "Drift");
        Settings map = new Settings("users-not-a-map");
        map.resources = "users";
        fails(map, List.of(users().put("response", "{\"data\":{\"1\":{\"id\":1}}}")), "Drift");
    }

    @Test
    void rejectsMessagesBelongingToAnotherParentAndInconsistentMoreFlagsBeforeAnyChildRow()
            throws Exception {
        for (boolean mismatch : List.of(false, true)) {
            Settings s = new Settings("bad-message-" + mismatch);
            s.resources = "messages";
            String child = entity("1", mismatch ? ",\"conversationId\":2" : "");
            ObjectNode step = messages("1", null, null, child);
            if (!mismatch)
                step.put(
                        "response",
                        "{\"data\":{\"messages\":[" + child + "]},\"pagination\":{\"more\":true}}");
            fails(s, List.of(conversations(null, null, 25, entity("1", "")), step), "Drift");
        }
    }

    @Test
    void rejectsBrokenJsonUtf8MimeAndDamagedSuccessBodiesWithoutRepeatingTheRequest()
            throws Exception {
        Settings s = new Settings("bad-envelopes");
        s.resources = "users";
        String[] invalid = {
            "[]",
            "null",
            "{}",
            "{\"data\":[null]}",
            "{\"data\":[],\"data\":[]}",
            "{\"data\":[{\"id\":1,\"id\":2}]}",
            "{\"data\":[]} []"
        };
        for (int i = 0; i < invalid.length; i++) {
            Settings bad = new Settings("bad-json-" + i);
            bad.resources = "users";
            bad.retries = 3;
            fails(bad, List.of(users().put("response", invalid[i])), "Drift");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings bad = new Settings(mode);
            bad.resources = "users";
            bad.retries = 3;
            fails(bad, List.of(users(entity("1", EXTRA)).put("mode", mode)), "Drift");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1")) {
            Settings bad = new Settings("mime-" + mime.length());
            bad.resources = "users";
            fails(bad, List.of(users().put("mime", mime)), "Drift");
        }
        Settings utf8 = new Settings("invalid-utf8");
        utf8.resources = "users";
        fails(
                utf8,
                List.of(
                        users().put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '{',
                                                            '"',
                                                            (byte) 0xc3,
                                                            '(',
                                                            '"',
                                                            ':',
                                                            '1',
                                                            '}'
                                                        }))),
                "Drift");
    }

    @Test
    void boundsRawRowsAndEncodedAndDecodedResponseBytesAtTheirExactThresholds() throws Exception {
        Settings rows = new Settings("row-limit");
        rows.resources = "users";
        rows.maxRows = 2;
        fails(rows, List.of(users(entity("1", ""), entity("2", ""), entity("3", ""))), "Drift");
        String prefix = "{\"id\":1,\"text\":\"数据", suffix = "\"}";
        int padding =
                1024
                        - users(prefix + suffix)
                                .path("response")
                                .asText()
                                .getBytes(StandardCharsets.UTF_8)
                                .length;
        String exact = prefix + "x".repeat(padding) + suffix;
        for (String mode : List.of("json", "gzip")) {
            Settings at = new Settings("bytes-at-" + mode);
            at.resources = "users";
            at.bytes = 1024;
            program(at.name, List.of(users(exact).put("mode", mode)));
            success(run(at));
            consumed(at.name, 1);
            assertRows(at.name, List.of(expected("users", null, exact)));
            Settings over = new Settings("bytes-over-" + mode);
            over.resources = "users";
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(users(prefix + "x".repeat(padding + 1) + suffix).put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings wire = new Settings("wire-stored-" + chunked);
            wire.resources = "users";
            wire.bytes = 1024;
            wire.retries = 3;
            fails(
                    wire,
                    List.of(users(exact).put("mode", "stored_gzip").put("chunked", chunked)),
                    "wire response exceeds max_response_bytes");
        }
    }

    @Test
    void honorsRetryAfterAndStopsPermanentFailuresWithoutForwardingBearerCredentials()
            throws Exception {
        String row = account("one", 1, EXTRA);
        for (int status : List.of(429, 500, 503)) {
            Settings s = new Settings("retry-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            accounts(null, null, 10)
                                    .put("status", status)
                                    .put("response", "private-provider-message")
                                    .put("Retry-After", status == 429 ? "1" : "0"),
                            accounts(null, null, 10, row)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, List.of(expected("accounts", null, row)));
            if (status == 429) delayAtLeast(s.name, 900);
        }
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            accounts(null, null, 10)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings redirect = new Settings("redirect");
        redirect.retries = 3;
        fails(
                redirect,
                List.of(accounts(null, null, 10).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void validatesEmailResourceAndBudgetOptionsBeforeAnyRequestAndAppliesNativePacing()
            throws Exception {
        Settings missing = new Settings("missing-email");
        missing.resources = "contacts";
        missing.email = null;
        fails(missing, List.of(), "contact_email");
        for (String key :
                List.of(
                        "account_page_size",
                        "conversation_page_size",
                        "max_pages_per_resource",
                        "max_message_conversations",
                        "max_rows_per_response",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms")) {
            Settings bad = new Settings("invalid-" + key);
            bad.override = key;
            bad.overrideValue = 0;
            fails(bad, List.of(), key);
        }
        Settings badResources = new Settings("duplicate-resource");
        badResources.resources = "users,users";
        fails(badResources, List.of(), "resources");
        Settings paced = new Settings("paced");
        paced.resources = "accounts,users";
        paced.interval = 650;
        program(
                paced.name,
                List.of(
                        accounts(null, "/accounts?index=10&size=10", 10),
                        accounts("10", null, 10),
                        users()));
        success(run(paced));
        consumed(paced.name, 3);
        // Attempt pacing starts before TLS; compare warm exchanges after the first handshake.
        List<String> times = engine.lines(paced.name + ".times");
        assertTrue(
                Long.parseLong(times.get(2)) - Long.parseLong(times.get(1)) >= 550,
                times.toString());
        assertRows(paced.name, List.of());
    }

    @Test
    void retainsTlsHostnameChecksAndCancelsTrickledResponsesBeforePublishing() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings hostname = new Settings("wrong-name");
        hostname.trust = wrongNameTrust;
        fails(hostname, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        Settings slow = new Settings("trickle-deadline");
        slow.timeout = 1500;
        slow.connect = 1000;
        slow.operation = 2500;
        slow.retries = 0;
        fails(slow, List.of(accounts(null, null, 10).put("mode", "trickle")), "Drift");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(slow.name + ".disconnect"));
        assertTrue(
                Long.parseLong(engine.lines(slow.name + ".disconnect").get(0))
                                - Long.parseLong(engine.lines(slow.name + ".started").get(0))
                        < 10000);
        Settings cancel = new Settings("cancel");
        program(cancel.name, List.of(accounts(null, null, 10).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(cancel, id, false));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancel.name + ".started"));
            success(engine.cancelJob(id));
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancel.name + ".disconnect"));
            running.get(30, TimeUnit.SECONDS);
            consumed(cancel.name, 1);
            assertRows(cancel.name, List.of());
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresACommittedAccountCursorWithoutRequeryingItsPreviousPage() throws Exception {
        Settings s = new Settings("account-savepoint");
        String a = account("first", 1, EXTRA), b = account("second", 1, EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                accounts(null, "/accounts?index=10&size=10", 10, a),
                                accounts("10", null, 10, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected("accounts", null, a)));
        program("account-restored", List.of(accounts("10", null, 10, b)));
        success(engine.executeSettings(s, id, true));
        consumed("account-restored", 1);
        assertRows(s.name, List.of(expected("accounts", null, a), expected("accounts", null, b)));
    }

    @Test
    void restoresACompletedMessageCursorAfterRevalidatingItsOriginalParent() throws Exception {
        Settings s = new Settings("child-cursor-savepoint");
        s.resources = "messages";
        String parent = entity("9007199254740993", EXTRA),
                a = entity("9007199254740994", EXTRA),
                b = entity("9007199254740995", EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                conversations(null, null, 25, parent),
                                messages("9007199254740993", null, "next+/=", a),
                                messages("9007199254740993", "next+/=", null, b)
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(expected("messages", 9007199254740993L, a)));
        program(
                "child-cursor-restored",
                List.of(
                        conversations(null, null, 25, parent),
                        messages("9007199254740993", "next+/=", null, b)));
        success(engine.executeSettings(s, id, true));
        consumed("child-cursor-restored", 2);
        assertRows(
                s.name,
                List.of(
                        expected("messages", 9007199254740993L, a),
                        expected("messages", 9007199254740993L, b)));
    }

    @Test
    void enforcesTheNativeFiftyMessageLimitAndTheIndependentCompletedParentBudget()
            throws Exception {
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 1; i <= 50; i++) {
            String raw = entity(Integer.toString(i), ",\"conversationId\":1");
            rows.add(raw);
            wanted.add(expected("messages", 1L, raw));
        }
        Settings at = new Settings("messages-fifty");
        at.resources = "messages";
        program(
                at.name,
                List.of(
                        conversations(null, null, 25, entity("1", "")),
                        messages("1", null, null, rows.toArray(new String[0]))));
        success(run(at));
        consumed(at.name, 2);
        assertRows(at.name, wanted);
        rows.add(entity("51", ",\"conversationId\":1"));
        Settings over = new Settings("messages-fifty-one");
        over.resources = "messages";
        fails(
                over,
                List.of(
                        conversations(null, null, 25, entity("1", "")),
                        messages("1", null, null, rows.toArray(new String[0]))),
                "native page size");
        Settings cap = new Settings("parent-budget");
        cap.resources = "messages";
        cap.parents = 1;
        program(
                cap.name,
                List.of(
                        conversations(null, null, 25, entity("1", ""), entity("2", "")),
                        messages("1", null, null)));
        Container.ExecResult result = run(cap);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains("max_message_conversations"), output);
        consumed(cap.name, 2);
        assertRows(cap.name, List.of());
    }

    @Test
    void restoresOrRejectsTheWholeHiddenParentPageBeforeContinuingItsUnfinishedMessageChild()
            throws Exception {
        for (boolean changed : List.of(false, true)) {
            Settings s = new Settings("parent-savepoint-" + changed);
            s.resources = "messages";
            String p1 = entity("1", EXTRA),
                    p2 = entity("2", EXTRA),
                    a = entity("1", ",\"conversationId\":1"),
                    b = entity("2", ",\"conversationId\":2");
            String id =
                    saveBlocked(
                            s,
                            List.of(
                                    conversations(null, null, 25, p1, p2),
                                    messages("1", null, null, a),
                                    messages("2", null, null, b).put("mode", "partial")));
            assertRows(s.name, List.of(expected("messages", 1L, a)));
            List<ObjectNode> steps = new ArrayList<>();
            steps.add(
                    conversations(null, null, 25, p1, changed ? p2.replace("数据", "changed") : p2));
            if (!changed) steps.add(messages("2", null, null, b));
            program("parent-restored-" + changed, steps);
            Container.ExecResult result = engine.executeSettings(s, id, true);
            if (changed) {
                String output = result.getStdout() + result.getStderr();
                assertNotEquals(0, result.getExitCode(), output);
                assertTrue(output.contains("checkpoint parent page changed before replay"), output);
            } else success(result);
            consumed("parent-restored-" + changed, changed ? 1 : 2);
            assertRows(
                    s.name,
                    changed
                            ? List.of(expected("messages", 1L, a))
                            : List.of(expected("messages", 1L, a), expected("messages", 2L, b)));
        }
    }

    @Test
    void restoresATerminalSavepointWithoutAnyAuthenticatedRequestOrDuplicateRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/drift-terminal.conf";
        String row = account("one", 1, EXTRA);
        program(s.name, List.of(accounts(null, null, 10, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> assertRows(s.name, List.of(expected("accounts", null, row))));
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
            assertRows(s.name, List.of(expected("accounts", null, row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesSerializedPartialUsersAndScopeThroughThePackagedReader() throws Exception {
        for (String mode :
                List.of("resume", "changed-prefix", "changed-suffix", "reordered-object")) {
            List<String> first = new ArrayList<>();
            for (int i = 1; i <= 33; i++)
                first.add(entity(Integer.toString(i), ",\"marker\":\"synthetic-response-record\""));
            List<String> second = new ArrayList<>(first);
            if (mode.equals("changed-prefix"))
                second.set(0, second.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                second.set(32, second.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 1; i <= 33; i++)
                    second.set(
                            i - 1, "{\"marker\":\"synthetic-response-record\",\"id\":" + i + "}");
            program(
                    "probe-" + mode,
                    List.of(
                            users(first.toArray(new String[0])),
                            users(second.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed("probe-" + mode, 2);
        }
        program(
                "probe-cycle",
                List.of(
                        conversations(
                                null,
                                "https://api.drift.com/conversations/list?page_token=same",
                                25,
                                entity("1", "")),
                        conversations(
                                "same",
                                "https://api.drift.com/conversations/list?page_token=same",
                                25,
                                entity("2", ""))));
        success(engine.probe("cycle"));
        consumed("probe-cycle", 2);
        program(
                "probe-budget",
                List.of(accounts(null, "/accounts?index=10&size=10", 10, account("one", 1, ""))));
        success(engine.probe("budget"));
        consumed("probe-budget", 1);
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String entity(String id, String extra) {
        return "{\"id\":" + id + extra + "}";
    }

    private static String account(String id, long owner, String extra) {
        return "{\"accountId\":"
                + JSON.getNodeFactory().textNode(id)
                + ",\"ownerId\":"
                + owner
                + extra
                + "}";
    }

    private static JsonNode expected(String resource, Long parent, String raw) throws IOException {
        JsonNode value = JSON.readTree(raw);
        ObjectNode result =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put(
                                "id",
                                value.path(resource.equals("accounts") ? "accountId" : "id")
                                        .asText());
        result.set(
                "conversation_id",
                parent == null
                        ? JSON.getNodeFactory().nullNode()
                        : JSON.readTree(parent.toString()));
        result.set("record", value);
        return result;
    }

    private static ObjectNode get(String host, String path, String response) {
        return JSON.createObjectNode()
                .put("host", host)
                .put("path", path)
                .put("response", response);
    }

    private static ObjectNode accounts(String index, String next, int size, String... rows) {
        ObjectNode step =
                get(
                        DriftPeer.HOST,
                        "/accounts",
                        "{\"data\":{\"accounts\":["
                                + String.join(",", rows)
                                + "]"
                                + (next == null
                                        ? ""
                                        : ",\"next\":" + JSON.getNodeFactory().textNode(next))
                                + "}}");
        ObjectNode query = step.putObject("query").put("size", Integer.toString(size));
        if (index != null) query.put("index", index);
        return step;
    }

    private static ObjectNode conversations(String token, String next, int limit, String... rows) {
        ObjectNode step =
                get(
                        DriftPeer.MODERN_HOST,
                        "/conversations/list",
                        "{\"data\":["
                                + String.join(",", rows)
                                + "]"
                                + (next == null
                                        ? ""
                                        : ",\"links\":{\"next\":"
                                                + JSON.getNodeFactory().textNode(next)
                                                + "}")
                                + "}");
        ObjectNode query = step.putObject("query");
        if (token == null) query.put("limit", Integer.toString(limit));
        else query.put("page_token", token);
        return step;
    }

    private static ObjectNode users(String... rows) {
        return get(DriftPeer.HOST, "/users/list", "{\"data\":[" + String.join(",", rows) + "]}");
    }

    private static ObjectNode contacts(String email, String offset, String next, String... rows) {
        ObjectNode step =
                get(DriftPeer.HOST, "/contacts", "{\"data\":[" + String.join(",", rows) + "]}");
        ObjectNode query = step.putObject("query").put("email", email);
        if (offset != null) query.put("offset", offset);
        if (next != null) step.put("Link", next);
        return step;
    }

    private static ObjectNode messages(String parent, String token, String next, String... rows) {
        ObjectNode step =
                get(
                        DriftPeer.HOST,
                        "/conversations/" + parent + "/messages",
                        "{\"data\":{\"messages\":["
                                + String.join(",", rows)
                                + "]},\"pagination\":{\"more\":"
                                + (next != null)
                                + ",\"next\":"
                                + (next == null ? "null" : JSON.getNodeFactory().textNode(next))
                                + "}}");
        if (token != null) step.putObject("query").put("next", token);
        return step;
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
        assertFalse(output.contains(DriftPeer.SECRET), "client secret leaked");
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
                                DriftPeer.PASSWORD,
                                "-keypass",
                                DriftPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DriftPeer.PASSWORD.toCharArray());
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
     * Configures the exact fixed native hosts and resource-specific bounds without shell text.
     *
     * <p>The PEM anchor and provider aliases belong exclusively to the integration container.
     */
    private static final class Settings {
        final String name;
        String trust = DriftIT.trust,
                config = "/drift.conf",
                resources = "accounts",
                email = EMAIL,
                override;
        Object overrideValue;
        int accountSize = 10,
                conversationSize = 25,
                pages = 10000,
                parents = 100000,
                maxRows = 20000,
                interval = 0,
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
                            .put("plugin_output", "drift_rows")
                            .put("token", DriftPeer.SECRET)
                            .put("tls_trust_certificate", trust)
                            .put("account_page_size", accountSize)
                            .put("conversation_page_size", conversationSize)
                            .put("max_pages_per_resource", pages)
                            .put("max_message_conversations", parents)
                            .put("max_rows_per_response", maxRows)
                            .put("min_request_interval_ms", interval)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (email != null) source.put("contact_email", email);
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
        private static final String PEER = "/tmp/drift-peer";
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
            String sourceMarker = "Drift { parallelism = 1 }";
            if (!document.contains(sourceMarker)) {
                throw new IOException("Missing Drift source in the fixture template");
            }
            document = document.replace(sourceMarker, "Drift " + settings.source());
            Path config = Files.createTempFile(template.getParent(), "drift-job-", ".conf");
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
            container.withExtraHost(DriftPeer.HOST, "127.0.0.1");
            container.withExtraHost(DriftPeer.MODERN_HOST, "127.0.0.1");
            container.withExtraHost("drift-trap.invalid", "127.0.0.1");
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
                stage(container, DriftPeer.class);
                stage(container, DriftRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Drift fixture", failure);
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
                    DriftPeer.class.getName(),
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
                    DriftRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/drift-" + name;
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
