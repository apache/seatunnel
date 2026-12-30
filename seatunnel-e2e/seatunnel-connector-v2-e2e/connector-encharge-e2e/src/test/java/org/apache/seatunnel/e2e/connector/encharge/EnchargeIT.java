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
package org.apache.seatunnel.e2e.connector.encharge;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.encharge.EnchargeRecoveryProbe;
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
 * Verifies native API-key collection reads, segment discovery and offset recovery through the Java
 * 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, native offset traversal, segment-parent
 * transitions and fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EnchargeIT extends TestSuiteBase {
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
        trust = identity("trusted", EnchargePeer.HOST);
        wrongTrust = identity("untrusted", EnchargePeer.HOST);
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
    void readsAllSevenNativeResourcesWithoutDroppingAnonymousOrCrossSegmentMemberships()
            throws Exception {
        Settings s = new Settings("all-seven");
        s.resources = null;
        String person = person("anonymous", ",\"email\":null,\"userId\":null" + EXTRA),
                account =
                        "{\"accountId\":123,\"name\":\"Account\",\"peopleCount\":1,\"status\":\"active\",\"services\":{},\"activeServices\":[],\"timezone\":\"UTC\",\"site\":\"https://encharge-trap.invalid/site\"}",
                tag = "{\"tag\":\"客户+/=\",\"description\":null}",
                segment =
                        "{\"id\":1.0,\"name\":\"First\",\"conditions\":{\"type\":\"group\",\"conditions\":[]}}",
                large = "{\"id\":9007199254740993,\"name\":\"Large exact id\"}",
                field =
                        "{\"name\":\"email\",\"type\":\"string\",\"readOnly\":false,\"array\":false}",
                schema =
                        "{\"name\":\"Company\",\"displayNamePlural\":\"Companies\",\"displayNameSingular\":\"Company\",\"fields\":[],\"associations\":[]}",
                member =
                        person(
                                "anonymous",
                                ",\"email\":null,\"segment_id\":\"provider-payload-value\""
                                        + EXTRA);
        program(
                s.name,
                List.of(
                        page("people", null, 0, 100, person),
                        account("public", account),
                        array("account_tags", tag),
                        array("segments", segment, large),
                        array("fields", field),
                        array("schemas", schema),
                        page("segment_people", "1", 0, 100, member),
                        page("segment_people", "9007199254740993", 0, 100, member)));
        success(run(s));
        consumed(s.name, 8);
        assertRows(
                s.name,
                List.of(
                        expected("people", "anonymous", null, person),
                        expected("accounts", "123", null, account),
                        expected("account_tags", "客户+/=", null, tag),
                        expected("segments", "1", "1", segment),
                        expected("segments", "9007199254740993", "9007199254740993", large),
                        expected("fields", "email", null, field),
                        expected("schemas", "Company", null, schema),
                        expected("segment_people", "anonymous", "1", member),
                        expected("segment_people", "anonymous", "9007199254740993", member)));
    }

    @Test
    void makesTheHistoricalFullAccountContractAnExplicitSelection() throws Exception {
        Settings s = new Settings("legacy-account");
        s.resources = "accounts";
        s.view = "legacy";
        String raw =
                "{\"accountId\":9007199254740993,\"companyInfo\":{\"summary\":\"fixture\"},\"apiKeys\":[\"synthetic-exported-account-key\"],\"writeKey\":\"synthetic-exported-write-key\",\"webhookSeed\":\"synthetic-exported-webhook-seed\"}";
        program(s.name, List.of(account("legacy", raw)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("accounts", "9007199254740993", null, raw)));
        Settings publicView = new Settings("public-account");
        publicView.resources = "accounts";
        String metadata = "{\"accountId\":1,\"name\":\"Account\",\"status\":\"active\"}";
        program(publicView.name, List.of(account("public", metadata)));
        success(run(publicView));
        consumed(publicView.name, 1);
        assertRows(publicView.name, List.of(expected("accounts", "1", null, metadata)));
    }

    @Test
    void discoversUnselectedSegmentsOnceAndReadsUnpagedDirectoriesBeyondPageSize()
            throws Exception {
        Settings s = new Settings("hidden-segments");
        s.resources = "segment_people";
        String member = person("p", "");
        program(
                s.name,
                List.of(
                        array("segments", "{\"id\":1}", "{\"id\":1.0}"),
                        page("segment_people", "1", 0, 100, member)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("segment_people", "p", "1", member)));
        Settings empty = new Settings("no-segments");
        empty.resources = "segment_people";
        program(empty.name, List.of(array("segments")));
        success(run(empty));
        consumed(empty.name, 1);
        assertRows(empty.name, List.of());
        Settings unpaged = new Settings("unpaged-tags");
        unpaged.resources = "account_tags";
        unpaged.page = 1;
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            String raw = "{\"tag\":\"tag-" + i + "\",\"count\":0}";
            rows.add(raw);
            wanted.add(expected("account_tags", "tag-" + i, null, raw));
        }
        program(unpaged.name, List.of(array("account_tags", rows.toArray(new String[0]))));
        success(run(unpaged));
        consumed(unpaged.name, 1);
        assertRows(unpaged.name, wanted);
    }

    @Test
    void preservesExactNumericIdentitiesAndRejectsExponentExpansionBeforePublication()
            throws Exception {
        Settings s = new Settings("numeric-identities");
        s.resources = "segment_people";
        String member = person("same", "");
        program(
                s.name,
                List.of(
                        array("segments", "{\"id\":0}", "{\"id\":-1.50}", "{\"id\":1e3}"),
                        page("segment_people", "0", 0, 100, member),
                        page("segment_people", "-1.5", 0, 100, member),
                        page("segment_people", "1000", 0, 100, member)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(
                s.name,
                List.of(
                        expected("segment_people", "same", "0", member),
                        expected("segment_people", "same", "-1.5", member),
                        expected("segment_people", "same", "1000", member)));
        for (String number : List.of("1e129", "1e1000000000", "1e-129")) {
            Settings bad = new Settings("numeric-over-" + number);
            bad.resources = "segments";
            bad.retries = 3;
            fails(
                    bad,
                    List.of(
                            array("segments")
                                    .put(
                                            "response",
                                            "{\"segments\":[{\"id\":1},{\"id\":" + number + "}]}")),
                    "Encharge");
        }
    }

    @Test
    void traversesFixedOffsetsAndEnforcesExactPageRowAndSegmentBudgets() throws Exception {
        Settings s = new Settings("offset-pages");
        s.page = 1;
        String a = person("a", ""), b = person("b", "");
        program(
                s.name,
                List.of(
                        page("people", null, 0, 1, a),
                        page("people", null, 1, 1, b),
                        page("people", null, 2, 1)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(expected("people", "a", null, a), expected("people", "b", null, b)));
        Settings budget = new Settings("page-budget");
        budget.page = 1;
        budget.pages = 1;
        fails(budget, List.of(page("people", null, 0, 1, a)), "max_pages_per_resource");
        Settings server = new Settings("server-page-over");
        server.page = 1;
        fails(server, List.of(page("people", null, 0, 1, a, b)), "row or page limit");
        Settings rows = new Settings("directory-row-over");
        rows.resources = "schemas";
        rows.maxRows = 1;
        fails(
                rows,
                List.of(array("schemas", "{\"name\":\"one\"}", "{\"name\":\"two\"}")),
                "row or page limit");
        Settings segments = new Settings("segment-cap-over");
        segments.resources = "segments";
        segments.segments = 1;
        fails(segments, List.of(array("segments", "{\"id\":1}", "{\"id\":2}")), "max_segments");
        Settings exact = new Settings("segment-cap-exact");
        exact.resources = "segments";
        exact.segments = 1;
        String raw = "{\"id\":1}";
        program(exact.name, List.of(array("segments", raw)));
        success(run(exact));
        consumed(exact.name, 1);
        assertRows(exact.name, List.of(expected("segments", "1", "1", raw)));
    }

    @Test
    void rejectsWrongResponseShapesAndRequiredIdentitiesBeforePublishingAPrefix() throws Exception {
        int i = 0;
        for (String resource : List.of("people", "account_tags", "segments", "fields", "schemas")) {
            Settings s = new Settings("shape-" + resource);
            s.resources = resource;
            ObjectNode step =
                    resource.equals("people") ? page(resource, null, 0, 100) : array(resource);
            fails(s, List.of(step.put("response", "{}")), "collection array");
        }
        for (String raw :
                List.of("[]", "{\"error\":\"private-provider-message\"}", "{\"people\":null}"))
            fails(
                    new Settings("envelope-" + i++),
                    List.of(page("people", null, 0, 100).put("response", raw)),
                    "Encharge");
        for (String raw : List.of("{}", "{\"id\":null}", "{\"id\":1}", "{\"id\":\" \"}"))
            fails(
                    new Settings("person-id-" + i++),
                    List.of(page("people", null, 0, 100, person("valid", ""), raw)),
                    "invalid id");
        for (String raw : List.of("{}", "{\"id\":\"1\"}", "{\"id\":null}")) {
            Settings s = new Settings("segment-id-" + i++);
            s.resources = "segments";
            fails(s, List.of(array("segments", "{\"id\":1}", raw)), "invalid id");
        }
        for (String resource : List.of("fields", "schemas", "account_tags")) {
            Settings s = new Settings("required-text-" + resource);
            s.resources = resource;
            String key = resource.equals("account_tags") ? "tag" : "name";
            fails(
                    s,
                    List.of(array(resource, "{\"" + key + "\":\"valid\"}", "{}")),
                    "invalid " + key);
        }
        Settings account = new Settings("account-id");
        account.resources = "accounts";
        fails(account, List.of(account("public", "{\"accountId\":\"1\"}")), "accountId");
    }

    @Test
    void validatesAccountSelectionResourcesAndFiniteOptionsBeforeAnyRequest() throws Exception {
        for (String key :
                List.of(
                        "page_size",
                        "max_pages_per_resource",
                        "max_rows_per_response",
                        "max_segments",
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
        Settings over = new Settings("page-101");
        over.page = 101;
        fails(over, List.of(), "page_size");
        Settings view = new Settings("invalid-view");
        view.view = "admin";
        fails(view, List.of(), "account_view");
        for (String resource : List.of("unknown", "people,people")) {
            Settings s = new Settings("resource-" + resource.length());
            s.resources = resource;
            fails(s, List.of(), "resources");
        }
        Settings key = new Settings("empty-key");
        key.override = "api_key";
        key.overrideValue = "";
        fails(key, List.of(), "api_key");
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
                            page("people", null, 0, 100)
                                    .put("status", status)
                                    .put("Retry-After", "1"),
                            page("people", null, 0, 100)));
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
                            page("people", null, 0, 100)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings huge = new Settings("huge-advice");
        huge.retries = 3;
        fails(
                huge,
                List.of(
                        page("people", null, 0, 100)
                                .put("status", 429)
                                .put("Retry-After", "99999")),
                "retry delay exceeds");
        Settings disconnected = new Settings("disconnect");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(
                        page("people", null, 0, 100).put("mode", "disconnect"),
                        page("people", null, 0, 100)));
        success(run(disconnected));
        consumed(disconnected.name, 2);
        fails(
                new Settings("redirect"),
                List.of(page("people", null, 0, 100).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsWireDecodedJsonUtf8MediaAndInvalidSuccessfulResponsesWithoutReplay()
            throws Exception {
        String empty = page("people", null, 0, 100).path("response").asText(),
                exact = empty + " ".repeat(1024 - empty.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("exact-" + mode);
            s.bytes = 1024;
            program(
                    s.name,
                    List.of(page("people", null, 0, 100).put("response", exact).put("mode", mode)));
            success(run(s));
            consumed(s.name, 1);
            Settings over = new Settings("over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(
                            page("people", null, 0, 100)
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
                            page("people", null, 0, 100)
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("gzip-" + mode);
            s.retries = 3;
            fails(s, List.of(page("people", null, 0, 100).put("mode", mode)), "Encharge");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    new Settings("mime-" + mime.length()),
                    List.of(page("people", null, 0, 100).put("mime", mime)),
                    "Encharge");
        fails(
                new Settings("utf8"),
                List.of(
                        page("people", null, 0, 100)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw : List.of("{\"people\":[],\"people\":[]}", empty + " {}"))
            fails(
                    new Settings("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("people", null, 0, 100).put("response", raw)),
                    "JSON");
        fails(
                new Settings("depth"),
                List.of(
                        page(
                                "people",
                                null,
                                0,
                                100,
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
        program(s.name, List.of(page("people", null, 0, 100).put("mode", "trickle")));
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
        fails(headers, List.of(page("people", null, 0, 100).put("delay_ms", 2500)), "deadline");
        Settings body = new Settings("body-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(body, List.of(page("people", null, 0, 100).put("mode", "trickle")), "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnected"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void restoresCommittedSegmentDiscoveryWithoutReadingTheDirectoryAgain() throws Exception {
        Settings s = new Settings("discovery-savepoint");
        s.resources = "segment_people";
        String raw = person("p", EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                array("segments", "{\"id\":1}"),
                                page("segment_people", "1", 0, 100, raw).put("mode", "partial")));
        assertRows(s.name, List.of());
        program("discovery-restored", List.of(page("segment_people", "1", 0, 100, raw)));
        success(engine.executeSettings(s, id, true));
        consumed("discovery-restored", 1);
        assertRows(s.name, List.of(expected("segment_people", "p", "1", raw)));
    }

    @Test
    void restoresThePendingSegmentAndOffsetWithoutReplayingCommittedMemberships() throws Exception {
        Settings parent = new Settings("parent-savepoint");
        parent.resources = "segment_people";
        String a = person("a", ""), b = person("b", "");
        String id =
                saveBlocked(
                        parent,
                        List.of(
                                array("segments", "{\"id\":1}", "{\"id\":2}"),
                                page("segment_people", "1", 0, 100, a),
                                page("segment_people", "2", 0, 100, b).put("mode", "partial")));
        program("parent-restored", List.of(page("segment_people", "2", 0, 100, b)));
        success(engine.executeSettings(parent, id, true));
        consumed("parent-restored", 1);
        assertRows(
                parent.name,
                List.of(
                        expected("segment_people", "a", "1", a),
                        expected("segment_people", "b", "2", b)));
        Settings offset = new Settings("offset-savepoint");
        offset.page = 1;
        String offsetId =
                saveBlocked(
                        offset,
                        List.of(
                                page("people", null, 0, 1, a),
                                page("people", null, 1, 1, b).put("mode", "partial")));
        program(
                "offset-restored",
                List.of(page("people", null, 1, 1, b), page("people", null, 2, 1)));
        success(engine.executeSettings(offset, offsetId, true));
        consumed("offset-restored", 2);
        assertRows(
                offset.name,
                List.of(expected("people", "a", null, a), expected("people", "b", null, b)));
    }

    @Test
    void checksPartialPeopleDirectoryAndMembershipReplayCopiesAndZeroWork() throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "changed-envelope",
                        "segment-partial",
                        "member-partial")) {
            boolean segments = mode.equals("segment-partial"),
                    member = mode.equals("member-partial");
            String resource = segments ? "segments" : member ? "segment_people" : "people",
                    parent = member ? "1" : null;
            List<String> rows = new ArrayList<>();
            for (int i = 1; i <= 33; i++)
                rows.add(
                        segments
                                ? "{\"id\":" + i + ",\"marker\":\"synthetic-response-record\"}"
                                : person(
                                        "person-" + i,
                                        ",\"marker\":\"synthetic-response-record\""));
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-prefix"))
                replay.set(0, replay.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                replay.set(32, replay.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 1; i <= 33; i++)
                    replay.set(
                            i - 1,
                            "{\"marker\":\"synthetic-response-record\",\"id\":\"person-"
                                    + i
                                    + "\"}");
            ObjectNode
                    first =
                            segments
                                    ? array(resource, rows.toArray(new String[0]))
                                    : page(resource, parent, 0, 33, rows.toArray(new String[0])),
                    second =
                            segments
                                    ? array(resource, replay.toArray(new String[0]))
                                    : page(resource, parent, 0, 33, replay.toArray(new String[0]));
            if (mode.equals("changed-envelope")) {
                ObjectNode envelope = (ObjectNode) JSON.readTree(second.path("response").asText());
                envelope.put("revision", 2);
                second.put("response", envelope.toString());
            }
            List<ObjectNode> steps = new ArrayList<>();
            if (member) steps.add(array("segments", "{\"id\":1}"));
            steps.add(first);
            steps.add(second);
            boolean reject = mode.startsWith("changed-");
            if (!reject && !segments) steps.add(page(resource, parent, 33, 33));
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
        s.config = "/encharge-terminal.conf";
        String row = person("terminal", EXTRA);
        program(s.name, List.of(page("people", null, 0, 100, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    assertRows(
                                            s.name,
                                            List.of(expected("people", "terminal", null, row))));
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
            assertRows(s.name, List.of(expected("people", "terminal", null, row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    private static String person(String id, String extra) {
        return "{\"id\":" + JSON.getNodeFactory().textNode(id) + extra + "}";
    }

    private static JsonNode expected(String resource, String id, String segment, String raw)
            throws IOException {
        ObjectNode row = JSON.createObjectNode().put("resource", resource).put("id", id);
        if (segment == null) row.putNull("segment_id");
        else row.put("segment_id", segment);
        row.set("record", JSON.readTree(raw));
        return row;
    }

    private static ObjectNode array(String resource, String... rows) {
        String key =
                resource.equals("people") || resource.equals("segment_people")
                        ? "people"
                        : resource.equals("account_tags")
                                ? "tags"
                                : resource.equals("fields")
                                        ? "items"
                                        : resource.equals("schemas") ? "objects" : "segments";
        String path = resource.equals("account_tags") ? "tags-management" : resource;
        ObjectNode root = JSON.createObjectNode();
        ArrayNode items = root.putArray(key);
        for (String raw : rows) {
            try {
                items.add(JSON.readTree(raw));
            } catch (IOException invalid) {
                throw new IllegalArgumentException("invalid independent fixture", invalid);
            }
        }
        return JSON.createObjectNode().put("path", "/v1/" + path).put("response", root.toString());
    }

    private static ObjectNode page(
            String resource, String segment, int offset, int limit, String... rows) {
        ObjectNode step = array(resource, rows);
        step.put(
                "path",
                resource.equals("people")
                        ? "/v1/people/all"
                        : "/v1/segments/" + segment + "/people");
        step.putObject("query")
                .put("limit", Integer.toString(limit))
                .put("offset", Integer.toString(offset));
        return step;
    }

    private static ObjectNode account(String view, String raw) {
        return JSON.createObjectNode()
                .put("path", view.equals("public") ? "/v1/accounts/info" : "/v1/accounts")
                .put("response", raw);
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
        assertFalse(output.contains(EnchargePeer.SECRET), "native API key leaked");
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
                                EnchargePeer.PASSWORD,
                                "-keypass",
                                EnchargePeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EnchargePeer.PASSWORD.toCharArray());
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
     * Supplies native resource/account selections and bounded segment discovery options.
     *
     * <p>Synthetic API keys are encoded in the runtime HOCON job, not passed in the command.
     */
    private static final class Settings {
        final String name;
        String trust = EnchargeIT.trust,
                config = "/encharge.conf",
                resources = "people",
                view = "public",
                override;
        Object overrideValue;
        int page = 100,
                pages = 10000,
                maxRows = 20000,
                segments = 10000,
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
                            .put("plugin_output", "encharge_rows")
                            .put("api_key", EnchargePeer.SECRET)
                            .put("tls_trust_certificate", trust)
                            .put("account_view", view)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
                            .put("max_rows_per_response", maxRows)
                            .put("max_segments", segments)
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
        private static final String PEER = "/tmp/encharge-peer";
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
            String sourceMarker = "Encharge { parallelism = 1 }";
            if (!document.contains(sourceMarker)) {
                throw new IOException("Missing Encharge source in the fixture template");
            }
            document = document.replace(sourceMarker, "Encharge " + settings.source());
            Path config = Files.createTempFile(template.getParent(), "encharge-job-", ".conf");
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
            container.withExtraHost(EnchargePeer.HOST, "127.0.0.1");
            container.withExtraHost("encharge-trap.invalid", "127.0.0.1");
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
                stage(container, EnchargePeer.class);
                stage(container, EnchargeRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Encharge fixture", failure);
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
                    EnchargePeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/encharge.conf",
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
                    EnchargeRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/encharge-" + name;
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
