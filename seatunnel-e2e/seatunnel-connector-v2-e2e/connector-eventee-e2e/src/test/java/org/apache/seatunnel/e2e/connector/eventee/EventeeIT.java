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
package org.apache.seatunnel.e2e.connector.eventee;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.eventee.EventeeRecoveryProbe;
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
 * Verifies native Bearer collection reads, combined content and response-group recovery through the
 * Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, unpaged response-group transitions and
 * fingerprinted cross-resource publication recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EventeeIT extends TestSuiteBase {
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
        trust = identity("trusted", EventeePeer.HOST);
        wrongTrust = identity("untrusted", EventeePeer.HOST);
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

    @Test
    void readsAllNineFamiliesUsingOnlyThreeNativeCallsAndPreservesFullRecords() throws Exception {
        Settings s = new Settings("all-nine");
        s.resources = null;
        String hall = numeric("9007199254740993", EXTRA),
                day = numeric("2", ",\"content_url\":\"https://eventee-trap.invalid/private\""),
                lecture = numeric("3", ",\"speakers\":[4],\"tracks\":[7]"),
                speaker = numeric("4", ",\"email\":null"),
                workshop = numeric("5", ",\"capacity\":10"),
                pause = numeric("6", ",\"start\":\"2024-06-01 10:00:00\""),
                track = numeric("7", ",\"color\":\"#ff0000\""),
                partner = numeric("8", ",\"sections\":[{\"type\":0,\"data\":\"{}\"}]"),
                participant =
                        person(
                                "anonymous-placeholder-no-at",
                                ",\"id\":9,\"account_deleted\":true,\"tickets\":[{\"number\":\"T-1\"}],\"checked_at\":null"
                                        + EXTRA);
        ObjectNode content = content();
        put(content, "halls", hall);
        put(content, "days", day);
        put(content, "lectures", lecture);
        put(content, "speakers", speaker);
        put(content, "workshops", workshop);
        put(content, "pauses", pause);
        put(content, "tracks", track);
        program(
                s.name,
                List.of(content, root("partners", partner), root("participants", participant)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("halls", "9007199254740993", hall),
                        expected("days", "2", day),
                        expected("lectures", "3", lecture),
                        expected("speakers", "4", speaker),
                        expected("workshops", "5", workshop),
                        expected("pauses", "6", pause),
                        expected("tracks", "7", track),
                        expected("partners", "8", partner),
                        expected("participants", "anonymous-placeholder-no-at", participant)));
    }

    @Test
    void readsOnlySelectedGroupsKeepsDuplicateParticipantsAndCompletesEmptyArraysWithoutProbes()
            throws Exception {
        Settings s = new Settings("selected-content");
        s.resources = "days,halls";
        ObjectNode content = content();
        String hall = numeric("1", ""), day = numeric("2", "");
        put(content, "halls", hall);
        put(content, "days", day);
        put(content, "speakers", numeric("3", ""));
        program(s.name, List.of(content));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("halls", "1", hall), expected("days", "2", day)));
        Settings duplicate = new Settings("duplicate-emails");
        String a = person("same", ",\"id\":1"), b = person("same", ",\"id\":2");
        program(duplicate.name, List.of(root("participants", a, b, a)));
        success(run(duplicate));
        consumed(duplicate.name, 1);
        assertRows(
                duplicate.name,
                List.of(
                        expected("participants", "same", a),
                        expected("participants", "same", b),
                        expected("participants", "same", a)));
        Settings empty = new Settings("empty-all");
        empty.resources = null;
        program(empty.name, List.of(content(), root("partners"), root("participants")));
        success(run(empty));
        consumed(empty.name, 3);
        assertRows(empty.name, List.of());
    }

    @Test
    void boundsAggregateSelectedContentRatherThanApplyingTheLimitSeparatelyToEachArray()
            throws Exception {
        Settings exact = new Settings("aggregate-exact");
        exact.resources = "halls,days";
        exact.maxRows = 2;
        ObjectNode good = content();
        String hall = numeric("1", ""), day = numeric("2", "");
        put(good, "halls", hall);
        put(good, "days", day);
        program(exact.name, List.of(good));
        success(run(exact));
        consumed(exact.name, 1);
        assertRows(exact.name, List.of(expected("halls", "1", hall), expected("days", "2", day)));
        Settings over = new Settings("aggregate-over");
        over.resources = "halls,days";
        over.maxRows = 1;
        fails(over, List.of(good), "max_rows_per_response");
        Settings standalone = new Settings("array-over");
        standalone.maxRows = 1;
        fails(
                standalone,
                List.of(root("participants", person("a", ""), person("b", ""))),
                "max_rows_per_response");
        Settings precision = new Settings("precise-numbers");
        precision.resources = "partners";
        String zero = numeric("0", ""),
                negative = numeric("-1.50", ""),
                exponent = numeric("1e3", "");
        program(precision.name, List.of(root("partners", zero, negative, exponent)));
        success(run(precision));
        consumed(precision.name, 1);
        assertRows(
                precision.name,
                List.of(
                        expected("partners", "0", zero),
                        expected("partners", "-1.5", negative),
                        expected("partners", "1000", exponent)));
        int i = 0;
        for (String id : List.of("1e129", "1e1000000000", "1e-129")) {
            Settings bad = new Settings("numeric-over-" + i++);
            bad.resources = "partners";
            bad.retries = 3;
            fails(
                    bad,
                    List.of(root("partners").put("response", "[{\"id\":1},{\"id\":" + id + "}]")),
                    "Eventee");
        }
    }

    @Test
    void validatesAllSelectedArraysAndIdentitiesBeforeAnyPrefixIsPublished() throws Exception {
        Settings shape = new Settings("content-shape");
        shape.resources = "halls,days";
        ObjectNode missing = content();
        put(missing, "halls", numeric("1", ""));
        ObjectNode raw = (ObjectNode) JSON.readTree(missing.path("response").asText());
        raw.putNull("days");
        fails(shape, List.of(missing.put("response", raw.toString())), "collection array");
        int i = 0;
        for (String value : List.of("{}", "{\"id\":null}", "{\"id\":\"1\"}", "[]")) {
            Settings bad = new Settings("numeric-id-" + i++);
            bad.resources = "partners";
            fails(bad, List.of(root("partners", numeric("1", ""), value)), "Eventee");
        }
        for (String value : List.of("{}", "{\"email\":null}", "{\"email\":1}", "{\"email\":\" \"}"))
            fails(
                    new Settings("email-id-" + i++),
                    List.of(root("participants", person("valid", ""), value)),
                    "email identity");
        for (String value : List.of("{}", "null", "{\"error\":\"private-provider-message\"}"))
            fails(
                    new Settings("root-shape-" + i++),
                    List.of(root("participants").put("response", value)),
                    "response envelope");
        Settings contentError = new Settings("content-error");
        contentError.resources = "halls";
        fails(
                contentError,
                List.of(
                        content()
                                .put(
                                        "response",
                                        "{\"halls\":[],\"error\":\"private-provider-message\"}")),
                "response envelope");
    }

    @Test
    void rejectsInvalidTokenResourcesAndFiniteOptionsWithoutDeliveringCredentials()
            throws Exception {
        for (String key :
                List.of(
                        "max_rows_per_response",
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
        Settings token = new Settings("invalid-token");
        token.override = "api_token";
        token.overrideValue = "";
        fails(token, List.of(), "api_token");
        for (String resource : List.of("unknown", "halls,halls")) {
            Settings s = new Settings("resource-" + resource.length());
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
                            root("participants").put("status", status).put("Retry-After", "1"),
                            root("participants")));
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
                            root("participants")
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings huge = new Settings("huge-advice");
        huge.retries = 3;
        fails(
                huge,
                List.of(root("participants").put("status", 429).put("Retry-After", "99999")),
                "retry delay exceeds");
        Settings disconnected = new Settings("disconnect");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(root("participants").put("mode", "disconnect"), root("participants")));
        success(run(disconnected));
        consumed(disconnected.name, 2);
        fails(
                new Settings("redirect"),
                List.of(root("participants").put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsWireDecodedJsonUtf8MediaAndInvalidSuccessfulResponsesWithoutReplay()
            throws Exception {
        String empty = root("participants").path("response").asText(),
                exact = empty + " ".repeat(1024 - empty.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("exact-" + mode);
            s.bytes = 1024;
            program(s.name, List.of(root("participants").put("response", exact).put("mode", mode)));
            success(run(s));
            consumed(s.name, 1);
            Settings over = new Settings("over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(root("participants").put("response", exact + " ").put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings s = new Settings("stored-" + chunked);
            s.bytes = 1024;
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            root("participants")
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("gzip-" + mode);
            s.retries = 3;
            fails(s, List.of(root("participants").put("mode", mode)), "Eventee");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    new Settings("mime-" + mime.length()),
                    List.of(root("participants").put("mime", mime)),
                    "Eventee");
        fails(
                new Settings("utf8"),
                List.of(
                        root("participants")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw : List.of("{\"participants\":[],\"participants\":[]}", empty + " {}"))
            fails(
                    new Settings("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(root("participants").put("response", raw)),
                    "JSON");
        fails(
                new Settings("depth"),
                List.of(
                        root(
                                "participants",
                                person(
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
        program(s.name, List.of(root("participants").put("mode", "trickle")));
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
        Settings headers = new Settings("header-deadline");
        headers.timeout = 1000;
        headers.operation = 1000;
        fails(headers, List.of(root("participants").put("delay_ms", 2500)), "deadline");
        Settings body = new Settings("body-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(body, List.of(root("participants").put("mode", "trickle")), "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnected"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void distinguishesNativeExhaustedQuotaFromOrdinaryBadRequestsAndBoundsItsWait()
            throws Exception {
        Settings s = new Settings("native-quota");
        s.retries = 1;
        program(
                s.name,
                List.of(
                        root("participants")
                                .put("status", 400)
                                .put("X-RateLimit-Remaining", "0")
                                .put("X-RateLimit-Limit", "200"),
                        root("participants")));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 60000);
        assertRows(s.name, List.of());
        Settings bounded = new Settings("quota-over-budget");
        bounded.retries = 1;
        bounded.retryDelay = 1000;
        fails(
                bounded,
                List.of(root("participants").put("status", 400).put("X-RateLimit-Remaining", "0")),
                "retry delay exceeds");
        Settings deadline = new Settings("quota-deadline");
        deadline.retries = 1;
        deadline.timeout = 1000;
        deadline.operation = 1000;
        fails(
                deadline,
                List.of(root("participants").put("status", 400).put("X-RateLimit-Remaining", "0")),
                "deadline");
        Settings duplicate = new Settings("quota-duplicate-header");
        duplicate.retries = 3;
        ObjectNode ambiguous = root("participants").put("status", 400);
        ambiguous.putArray("X-RateLimit-Remaining").add("0").add("0");
        fails(duplicate, List.of(ambiguous), "HTTP 400");
        Settings ordinary = new Settings("ordinary-400");
        ordinary.retries = 3;
        fails(
                ordinary,
                List.of(
                        root("participants")
                                .put("status", 400)
                                .put("X-RateLimit-Remaining", "10")
                                .put("response", "private-provider-message")),
                "HTTP 400");
    }

    @Test
    void restoresEachCompletedResponseGroupWithoutReplayingEarlierNativeCalls() throws Exception {
        Settings s = new Settings("content-savepoint");
        s.resources = "halls,partners,participants";
        ObjectNode content = content();
        String hall = numeric("1", ""), partner = numeric("2", ""), person = person("p", "");
        put(content, "halls", hall);
        String id =
                saveBlocked(s, List.of(content, root("partners", partner).put("mode", "partial")));
        program(
                "content-restored",
                List.of(root("partners", partner), root("participants", person)));
        success(engine.executeSettings(s, id, true));
        consumed("content-restored", 2);
        assertRows(
                s.name,
                List.of(
                        expected("halls", "1", hall),
                        expected("partners", "2", partner),
                        expected("participants", "p", person)));
        Settings array = new Settings("partners-savepoint");
        array.resources = "partners,participants";
        String second =
                saveBlocked(
                        array,
                        List.of(
                                root("partners", partner),
                                root("participants", person).put("mode", "partial")));
        program("partners-restored", List.of(root("participants", person)));
        success(engine.executeSettings(array, second, true));
        consumed("partners-restored", 1);
        assertRows(
                array.name,
                List.of(expected("partners", "2", partner), expected("participants", "p", person)));
    }

    @Test
    void restoresTerminalStateWithoutAnyHttpRequestOrDuplicateResult() throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/eventee-terminal.conf";
        String raw = person("p", EXTRA);
        program(s.name, List.of(root("participants", raw)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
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
        Future<Container.ExecResult> restored =
                tasks.submit(() -> engine.executeSettings(s, id, true));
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
        assertRows(s.name, List.of(expected("participants", "p", raw)));
    }

    @Test
    void checksCrossResourceAndParticipantPartialReplayCompleteDigestsCopiesAndZeroWork()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "participant-partial",
                        "changed-prefix",
                        "changed-suffix",
                        "changed-unselected",
                        "changed-envelope",
                        "reordered-object")) {
            boolean participant = mode.equals("participant-partial");
            ObjectNode first = participant ? root("participants") : content();
            List<String> halls = new ArrayList<>(),
                    days = new ArrayList<>(),
                    people = new ArrayList<>();
            for (int i = 1; i <= 33; i++) {
                String raw =
                        numeric(Integer.toString(i), ",\"marker\":\"synthetic-response-record\"");
                if (i <= 16) halls.add(raw);
                else days.add(raw);
                people.add(
                        person(
                                "anonymous-" + i,
                                ",\"id\":" + i + ",\"marker\":\"synthetic-response-record\""));
            }
            if (participant) first = root("participants", people.toArray(new String[0]));
            else {
                put(first, "halls", halls.toArray(new String[0]));
                put(first, "days", days.toArray(new String[0]));
                put(first, "tracks", numeric("99", ",\"marker\":\"unselected\""));
            }
            ObjectNode second = first.deepCopy();
            JsonNode replay = JSON.readTree(second.path("response").asText());
            if (mode.equals("changed-prefix"))
                ((ObjectNode) replay.path("halls").get(0)).put("marker", "changed");
            if (mode.equals("changed-suffix"))
                ((ObjectNode) replay.path("days").get(16)).put("marker", "changed");
            if (mode.equals("changed-unselected"))
                ((ObjectNode) replay.path("tracks").get(0)).put("marker", "changed");
            if (mode.equals("changed-envelope")) ((ObjectNode) replay).put("revision", 2);
            if (mode.equals("reordered-object")) {
                for (String key : List.of("halls", "days")) {
                    ArrayNode array = (ArrayNode) replay.path(key);
                    for (int i = 0; i < array.size(); i++) {
                        JsonNode row = array.get(i);
                        array.set(
                                i,
                                JSON.createObjectNode()
                                        .put("marker", "synthetic-response-record")
                                        .set("id", row.get("id")));
                    }
                }
                ObjectNode reordered = JSON.createObjectNode();
                List<String> keys = new ArrayList<>();
                replay.fieldNames().forEachRemaining(keys::add);
                Collections.reverse(keys);
                for (String key : keys) reordered.set(key, replay.get(key));
                replay = reordered;
            }
            second.put("response", replay.toString());
            program("probe-" + mode, List.of(first, second));
            success(engine.probe(mode));
            consumed("probe-" + mode, 2);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String numeric(String id, String extra) {
        return "{\"id\":" + id + extra + "}";
    }

    private static String person(String email, String extra) {
        return "{\"email\":" + JSON.getNodeFactory().textNode(email) + extra + "}";
    }

    private static JsonNode expected(String resource, String id, String raw) throws IOException {
        return JSON.createObjectNode()
                .put("resource", resource)
                .put("id", id)
                .set("record", JSON.readTree(raw));
    }

    private static ObjectNode root(String resource, String... rows) {
        ArrayNode array = JSON.createArrayNode();
        for (String raw : rows)
            try {
                array.add(JSON.readTree(raw));
            } catch (IOException bad) {
                throw new IllegalArgumentException("invalid independent fixture", bad);
            }
        return JSON.createObjectNode()
                .put("path", "/public/api/v1/" + resource)
                .put("response", array.toString());
    }

    private static ObjectNode content() {
        ObjectNode response = JSON.createObjectNode();
        for (String key :
                List.of("halls", "days", "lectures", "speakers", "workshops", "pauses", "tracks"))
            response.putArray(key);
        return JSON.createObjectNode()
                .put("path", "/public/api/v1/content")
                .put("response", response.toString());
    }

    private static void put(ObjectNode step, String key, String... rows) throws IOException {
        ObjectNode response = (ObjectNode) JSON.readTree(step.path("response").asText());
        ArrayNode array = response.putArray(key);
        for (String raw : rows) array.add(JSON.readTree(raw));
        step.put("response", response.toString());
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
            assertTrue(parsed.isObject() && parsed.size() == 3, line);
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
        assertFalse(output.contains(EventeePeer.SECRET), "private Bearer token leaked");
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
                                EventeePeer.PASSWORD,
                                "-keypass",
                                EventeePeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EventeePeer.PASSWORD.toCharArray());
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
     * Supplies event-scoped native resource selections and finite response budgets.
     *
     * <p>Source arguments are rendered as a JSON object in the runtime HOCON fixture.
     */
    private static final class Settings {
        final String name;
        String trust = EventeeIT.trust,
                config = "/eventee.conf",
                resources = "participants",
                override;
        Object overrideValue;
        int maxRows = 20000,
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
                            .put("plugin_output", "eventee_rows")
                            .put("api_token", EventeePeer.SECRET)
                            .put("tls_trust_certificate", trust)
                            .put("max_rows_per_response", maxRows)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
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
        private static final String PEER = "/tmp/eventee-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        private Container.ExecResult executeSettings(
                Settings settings, String jobId, boolean restore)
                throws IOException, InterruptedException {
            // Discovery reads the template before CLI variables are applied. Its source must
            // always be a concrete plugin object, not an unresolved substitution.
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    settings.config,
                    getConnectorModulePath(),
                    getConnectorNamePrefix(),
                    getConnectorType(),
                    SEATUNNEL_HOME);
            String template =
                    Files.readString(ContainerUtil.getResourcesFile(settings.config).toPath());
            String document =
                    template.replace("Eventee { parallelism = 1 }", "Eventee " + settings.source());
            if (document.equals(template)) {
                throw new IOException("Missing Eventee source in the fixture template");
            }
            Path config = Files.createTempFile(fixtures, "eventee-job-", ".conf");
            String file = config.getFileName().toString();
            try {
                Files.writeString(config, document);
                install(config, file);
            } finally {
                Files.deleteIfExists(config);
            }
            List<String> command =
                    new ArrayList<>(
                            List.of(
                                    Path.of(SEATUNNEL_HOME, "bin", getStartShellName()).toString(),
                                    "--config",
                                    PEER + "/" + file,
                                    restore ? getRestoreCommand() : "--set-job-id",
                                    jobId,
                                    "-i",
                                    "api.output=" + settings.name));
            command.addAll(getExtraStartShellCommands());
            return executeCommand(server, command);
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
            container.withExtraHost(EventeePeer.HOST, "127.0.0.1");
            container.withExtraHost("eventee-trap.invalid", "127.0.0.1");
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
                stage(container, EventeePeer.class);
                stage(container, EventeeRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Eventee fixture", failure);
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
                    EventeePeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/eventee.conf",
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
                    EventeeRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/eventee-" + name;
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
