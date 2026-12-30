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
package org.apache.seatunnel.e2e.connector.ezofficeinventory;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.ezofficeinventory.EZOfficeInventoryRecoveryProbe;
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
 * Checks all seventeen native legacy families and their sequence-owned histories through Zeta.
 *
 * <p>Independent Java TLS fixtures assert exact request contracts and checkpoint behavior.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EZOfficeInventoryIT extends TestSuiteBase {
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
        trust = identity("trusted", EZOfficeInventoryPeer.HOST);
        wrongTrust = identity("untrusted", EZOfficeInventoryPeer.HOST);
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

    private static final String FIRST = "2024-02-29T00:00:00Z", LAST = "2024-03-01T00:00:00Z";

    @Test
    void readsSeventeenNativeFamiliesWithWrappedRecordsAndCorrectSequenceOwnedHistory()
            throws Exception {
        Settings s = new Settings("all-families");
        s.resources = null;
        List<ObjectNode> steps = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (String resource :
                List.of(
                        "inventories",
                        "assets",
                        "checked_out_assets",
                        "asset_stocks",
                        "members",
                        "locations",
                        "groups",
                        "subgroups",
                        "vendors",
                        "labels",
                        "custom_fields",
                        "purchase_orders",
                        "bundles",
                        "carts",
                        "inventory_histories",
                        "asset_histories",
                        "asset_stock_histories")) {
            String seq =
                    resource.equals("inventories") || resource.equals("inventory_histories")
                            ? "11"
                            : resource.equals("assets") || resource.equals("asset_histories")
                                    ? "22"
                                    : "33";
            boolean history = resource.endsWith("histories");
            ObjectNode record =
                    history
                            ? history("2024-02-29 12:00:00", 1)
                            : record(resource, "9007199254740993", seq);
            steps.add(page(resource, history ? seq : null, 1, record));
            wanted.add(
                    expected(
                            resource,
                            history ? seq : null,
                            expectedIdentity(resource, "9007199254740993"),
                            record));
        }
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 17);
        assertRows(s.name, wanted);
    }

    @Test
    void discoversThreeHiddenParentFamiliesOnceAndRetainsDuplicateParentData() throws Exception {
        Settings s = new Settings("hidden-parents");
        s.resources = "inventory_histories,asset_histories,asset_stock_histories";
        ObjectNode inv = record("inventories", "inventory-A", "7"),
                asset = record("assets", "asset-A", "8"),
                stock = record("asset_stocks", "stock-A", "9"),
                h = history("2024-02-29 00:00:00", 1);
        program(
                s.name,
                List.of(
                        page(
                                "inventories",
                                null,
                                1,
                                inv,
                                record("inventories", "another-label", "7")),
                        page("assets", null, 1, asset),
                        page("asset_stocks", null, 1, stock),
                        page("inventory_histories", "7", 1, h),
                        page("asset_histories", "8", 1, h),
                        page("asset_stock_histories", "9", 1, h)));
        success(run(s));
        consumed(s.name, 6);
        assertRows(
                s.name,
                List.of(
                        expected("inventory_histories", "7", null, h),
                        expected("asset_histories", "8", null, h),
                        expected("asset_stock_histories", "9", null, h)));
        Settings duplicate = new Settings("parent-data-duplicates");
        duplicate.resources = "inventories,inventory_histories";
        program(
                duplicate.name,
                List.of(
                        page("inventories", null, 1, inv, inv),
                        page("inventory_histories", "7", 1, h, h)));
        success(run(duplicate));
        consumed(duplicate.name, 2);
        assertRows(
                duplicate.name,
                List.of(
                        expected("inventories", null, "inventory-A", inv),
                        expected("inventories", null, "inventory-A", inv),
                        expected("inventory_histories", "7", null, h),
                        expected("inventory_histories", "7", null, h)));
        Settings empty = new Settings("no-parents");
        empty.resources = s.resources;
        program(
                empty.name,
                List.of(
                        page("inventories", null, 1),
                        page("assets", null, 1),
                        page("asset_stocks", null, 1)));
        success(run(empty));
        consumed(empty.name, 3);
        assertRows(empty.name, List.of());
    }

    @Test
    void followsNativeTwentyFiveAndFiveRowPagesWithoutStoppingAtOldHistoryRows() throws Exception {
        Settings members = new Settings("directory-pages");
        JsonNode[] records = new JsonNode[25];
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            records[i] = record("members", Integer.toString(i + 1), null);
            wanted.add(expected("members", null, Integer.toString(i + 1), records[i]));
        }
        program(members.name, List.of(page("members", null, 1, records), page("members", null, 2)));
        success(run(members));
        consumed(members.name, 2);
        assertRows(members.name, wanted);
        Settings s = new Settings("history-pages");
        s.resources = "inventory_histories";
        ObjectNode parent = record("inventories", "db-identifier-not-path", "7"),
                old = history("2020-01-01 00:00:00", 1),
                inside = history("2024-02-29 10:00:00", 2);
        program(
                s.name,
                List.of(
                        page("inventories", null, 1, parent),
                        page("inventory_histories", "7", 1, old, old, old, old, old),
                        page("inventory_histories", "7", 2, inside)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("inventory_histories", "7", null, inside)));
        Settings budget = new Settings("page-budget");
        budget.pages = 1;
        fails(budget, List.of(page("members", null, 1, records)), "max_pages_per_resource");
    }

    @Test
    void filtersInclusiveStartExclusiveEndAndInterpretsExplicitHistoryTimezoneWithoutGuessingDst()
            throws Exception {
        Settings s = new Settings("history-bounds");
        s.resources = "inventory_histories";
        ObjectNode parent = record("inventories", "i", "7"),
                before = history("2024-02-28 23:59:59", 1),
                start = history("2024-02-29 00:00:00", 2),
                end = history("2024-03-01 00:00:00", 3),
                inside = history("2024-02-29 23:59:59", 4);
        program(
                s.name,
                List.of(
                        page("inventories", null, 1, parent),
                        page("inventory_histories", "7", 1, end, start, before, inside)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(
                        expected("inventory_histories", "7", null, start),
                        expected("inventory_histories", "7", null, inside)));
        Settings local = new Settings("history-timezone");
        local.resources = s.resources;
        local.zone = "America/New_York";
        ObjectNode localStart = history("2024-02-28 19:00:00", 5);
        program(
                local.name,
                List.of(
                        page("inventories", null, 1, parent),
                        page("inventory_histories", "7", 1, localStart)));
        success(run(local));
        consumed(local.name, 2);
        assertRows(local.name, List.of(expected("inventory_histories", "7", null, localStart)));
        int n = 0;
        for (String invalid :
                List.of(
                        "2024-02-30 12:00:00",
                        "2024-02-29T00:00:00Z",
                        "2024-03-10 02:30:00",
                        "2024-11-03 01:30:00")) {
            Settings bad = new Settings("bad-history-time-" + n++);
            bad.resources = s.resources;
            bad.zone = "America/New_York";
            bad.start = "2024-01-01T00:00:00Z";
            bad.end = "2025-01-01T00:00:00Z";
            fails(
                    bad,
                    List.of(
                            page("inventories", null, 1, parent),
                            page("inventory_histories", "7", 1, history(invalid, 1))),
                    "history updated_at");
        }
    }

    @Test
    void rejectsInvalidEnvelopesIdentitiesParentsAndFiniteBudgetsBeforePublishingAnyPrefix()
            throws Exception {
        int n = 0;
        for (String raw :
                List.of(
                        "[]",
                        "null",
                        "{\"error\":\"private-provider-message\"}",
                        "{\"members\":null}",
                        "{\"members\":{}}",
                        "{\"members\":[null]}",
                        "{\"members\":[{\"id\":1},{\"id\":\"2\"}]}")) {
            Settings s = new Settings("bad-envelope-" + n++);
            s.retries = 3;
            fails(s, List.of(page("members", null, 1).put("response", raw)), "EZOfficeInventory");
        }
        for (String family : List.of("groups", "vendors")) {
            Settings s = new Settings("bad-wrapper-" + family);
            s.resources = family;
            String field = family.equals("groups") ? "groups" : "vendors";
            fails(
                    s,
                    List.of(
                            page(family, null, 1)
                                    .put("response", "{\"" + field + "\":[{\"id\":1}]}")),
                    "wrapped");
        }
        Settings missing = new Settings("missing-sequence");
        missing.resources = "inventory_histories";
        ObjectNode noSequence = record("inventories", "i", null);
        fails(missing, List.of(page("inventories", null, 1, noSequence)), "sequence_num");
        Settings directory = new Settings("optional-sequence");
        directory.resources = "inventories";
        program(directory.name, List.of(page("inventories", null, 1, noSequence)));
        success(run(directory));
        consumed(directory.name, 1);
        assertRows(directory.name, List.of(expected("inventories", null, "i", noSequence)));
        ObjectNode a = record("inventories", "a", "7"), b = record("inventories", "b", "8");
        Settings over = new Settings("parent-over");
        over.resources = "inventory_histories";
        over.parents = 1;
        fails(over, List.of(page("inventories", null, 1, a, b)), "max_parents");
        Settings exact = new Settings("parent-exact");
        exact.resources = over.resources;
        exact.parents = 2;
        program(
                exact.name,
                List.of(
                        page("inventories", null, 1, a, b),
                        page("inventory_histories", "7", 1),
                        page("inventory_histories", "8", 1)));
        success(run(exact));
        consumed(exact.name, 3);
        assertRows(exact.name, List.of());
        Settings rowCap = new Settings("row-cap");
        rowCap.rows = 1;
        fails(
                rowCap,
                List.of(
                        page(
                                "members",
                                null,
                                1,
                                record("members", "1", null),
                                record("members", "2", null))),
                "row or native page limit");
        JsonNode[] tooMany = new JsonNode[26];
        for (int i = 0; i < 26; i++) tooMany[i] = record("members", Integer.toString(i), null);
        fails(
                new Settings("native-overflow"),
                List.of(page("members", null, 1, tooMany)),
                "native page limit");
        for (String sequence : List.of("-1", "1.5", "1e1000000")) {
            Settings bad = new Settings("sequence-" + n++);
            bad.resources = "inventory_histories";
            ObjectNode parent = record("inventories", "i", null);
            parent.set("sequence_num", JSON.readTree(sequence));
            fails(bad, List.of(page("inventories", null, 1, parent)), "sequence_num");
        }
    }

    @Test
    void validatesTenantDatesResourceSelectionAndBudgetsBeforeDeliveringTheToken()
            throws Exception {
        int n = 0;
        for (String tenant :
                List.of(
                        "",
                        "Tenant",
                        "a.b",
                        "https://a",
                        "a/../../x",
                        "a@evil",
                        "a:443",
                        "-a",
                        "a-")) {
            Settings s = new Settings("tenant-" + n++);
            s.tenant = tenant;
            fails(s, List.of(), "subdomain");
        }
        for (String date :
                List.of(
                        "2024-02-30T00:00:00Z",
                        "2024-02-29",
                        "2024-02-29T00:00:00+00:00",
                        "2024-02-29T00:00:00.000Z")) {
            Settings s = new Settings("date-" + n++);
            s.start = date;
            fails(s, List.of(), "start_date");
        }
        Settings reverse = new Settings("empty-explicit-window");
        reverse.end = FIRST;
        fails(reverse, List.of(), "end_date");
        Settings zone = new Settings("invalid-zone");
        zone.zone = "not/a/zone";
        fails(zone, List.of(), "history_timezone");
        for (String resource : List.of("unknown", "members,members", "")) {
            Settings s = new Settings("selection-" + n++);
            s.resources = resource;
            fails(s, List.of(), "resources");
        }
        for (String key :
                List.of(
                        "max_pages_per_resource",
                        "max_parents",
                        "max_rows_per_response",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms",
                        "max_retry_delay_ms")) {
            Settings s = new Settings("budget-" + key);
            s.override = key;
            s.overrideValue = 0;
            fails(s, List.of(), key);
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
                            page("members", null, 1).put("status", status).put("Retry-After", "1"),
                            page("members", null, 1)));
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
                            page("members", null, 1)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings huge = new Settings("huge-advice");
        huge.retries = 3;
        fails(
                huge,
                List.of(page("members", null, 1).put("status", 429).put("Retry-After", "99999")),
                "retry delay exceeds");
        Settings disconnected = new Settings("disconnect");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(
                        page("members", null, 1).put("mode", "disconnect"),
                        page("members", null, 1)));
        success(run(disconnected));
        consumed(disconnected.name, 2);
        fails(
                new Settings("redirect"),
                List.of(page("members", null, 1).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsWireDecodedJsonUtf8MediaAndInvalidSuccessfulResponsesWithoutReplay()
            throws Exception {
        String empty = page("members", null, 1).path("response").asText(),
                exact = empty + " ".repeat(1024 - empty.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("exact-" + mode);
            s.bytes = 1024;
            program(
                    s.name,
                    List.of(page("members", null, 1).put("response", exact).put("mode", mode)));
            success(run(s));
            consumed(s.name, 1);
            Settings over = new Settings("over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(
                            page("members", null, 1)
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
                            page("members", null, 1)
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("gzip-" + mode);
            s.retries = 3;
            fails(s, List.of(page("members", null, 1).put("mode", mode)), "EZOfficeInventory");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    new Settings("mime-" + mime.length()),
                    List.of(page("members", null, 1).put("mime", mime)),
                    "EZOfficeInventory");
        fails(
                new Settings("utf8"),
                List.of(
                        page("members", null, 1)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw : List.of("{\"clients\":[],\"clients\":[]}", empty + " {}"))
            fails(
                    new Settings("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("members", null, 1).put("response", raw)),
                    "JSON");
        fails(
                new Settings("depth"),
                List.of(
                        page("members", null, 1)
                                .put(
                                        "response",
                                        "{\"members\":[],\"nested\":"
                                                + "[".repeat(95)
                                                + "0"
                                                + "]".repeat(95)
                                                + "}")),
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
        program(s.name, List.of(page("members", null, 1).put("mode", "trickle")));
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
                    .until(() -> engine.exists(s.name + ".disconnect"));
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
        fails(headers, List.of(page("members", null, 1).put("delay_ms", 2500)), "deadline");
        Settings body = new Settings("body-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(body, List.of(page("members", null, 1).put("mode", "trickle")), "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnect"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void restoresPendingAndCommittedParentDiscoveryAndTheCorrectHistoryParent() throws Exception {
        ObjectNode parent = record("inventories", "not-path", "7"),
                next = record("inventories", "second", "8"),
                a = history("2024-02-29 10:00:00", 1),
                b = history("2024-02-29 11:00:00", 2);
        Settings pending = new Settings("save-pending-parent");
        pending.resources = "inventory_histories";
        String id =
                saveBlocked(
                        pending,
                        List.of(page("inventories", null, 1, parent).put("mode", "partial")));
        assertRows(pending.name, List.of());
        program(
                pending.name,
                List.of(
                        page("inventories", null, 1, parent),
                        page("inventory_histories", "7", 1, a)));
        success(pending.runJob(engine, id, true));
        consumed(pending.name, 2);
        assertRows(pending.name, List.of(expected("inventory_histories", "7", null, a)));
        Settings committed = new Settings("save-parent-committed");
        committed.resources = pending.resources;
        id =
                saveBlocked(
                        committed,
                        List.of(
                                page("inventories", null, 1, parent),
                                page("inventory_histories", "7", 1, a).put("mode", "partial")));
        assertRows(committed.name, List.of());
        program(committed.name, List.of(page("inventory_histories", "7", 1, a)));
        success(committed.runJob(engine, id, true));
        consumed(committed.name, 1);
        assertRows(committed.name, List.of(expected("inventory_histories", "7", null, a)));
        Settings switching = new Settings("save-parent-switch");
        switching.resources = pending.resources;
        id =
                saveBlocked(
                        switching,
                        List.of(
                                page("inventories", null, 1, parent, next),
                                page("inventory_histories", "7", 1, a),
                                page("inventory_histories", "8", 1, b).put("mode", "partial")));
        assertRows(switching.name, List.of(expected("inventory_histories", "7", null, a)));
        program(switching.name, List.of(page("inventory_histories", "8", 1, b)));
        success(switching.runJob(engine, id, true));
        consumed(switching.name, 1);
        assertRows(
                switching.name,
                List.of(
                        expected("inventory_histories", "7", null, a),
                        expected("inventory_histories", "8", null, b)));
    }

    @Test
    void restoresTheNextNativePageWithoutReplayingCommittedDirectoryRecords() throws Exception {
        Settings s = new Settings("save-native-page");
        JsonNode[] first = new JsonNode[25];
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            first[i] = record("members", Integer.toString(i + 1), null);
            wanted.add(expected("members", null, Integer.toString(i + 1), first[i]));
        }
        ObjectNode last = record("members", "26", null);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("members", null, 1, first),
                                page("members", null, 2, last).put("mode", "partial")));
        assertRows(s.name, wanted);
        program(s.name, List.of(page("members", null, 2, last)));
        success(s.runJob(engine, id, true));
        consumed(s.name, 1);
        wanted.add(expected("members", null, "26", last));
        assertRows(s.name, wanted);
    }

    @Test
    void restoresTerminalEngineStateWithoutReadingACompletedResourceAgain() throws Exception {
        Settings s = new Settings("save-terminal");
        s.config = "/ezofficeinventory-terminal.conf";
        ObjectNode row = record("members", "1", null);
        program(s.name, List.of(page("members", null, 1, row)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
        try {
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(() -> engine.rows(s.name).size() == 1);
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("members", null, "1", row)));
        program(s.name, List.of());
        Future<Container.ExecResult> restored = tasks.submit(() -> s.runJob(engine, id, true));
        try {
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            success(engine.cancelJob(id));
            restored.get(30, TimeUnit.SECONDS);
        } finally {
            if (!restored.isDone()) {
                engine.cancelJob(id);
                restored.cancel(true);
            }
        }
        consumed(s.name, 0);
        assertRows(s.name, List.of(expected("members", null, "1", row)));
    }

    @Test
    void checksPartialDirectoriesHistoriesFrozenUpperBoundsAndChangedCompleteResponseReplay()
            throws Exception {
        for (String mode :
                List.of(
                        "members",
                        "history",
                        "changed-prefix",
                        "changed-suffix",
                        "changed-order",
                        "changed-length",
                        "reordered-object",
                        "frozen-upper",
                        "zero")) {
            Settings s = new Settings("probe-" + mode);
            List<ObjectNode> steps = new ArrayList<>();
            boolean history = mode.equals("history");
            String family = history ? "inventory_histories" : "members",
                    parent = history ? "7" : null;
            if (!mode.equals("zero")) {
                if (history)
                    steps.add(page("inventories", null, 1, record("inventories", "i", "7")));
                JsonNode[] records = new JsonNode[5];
                for (int i = 0; i < 5; i++)
                    records[i] =
                            history
                                    ? history("2024-02-29 12:00:00", i + 1)
                                    : record("members", Integer.toString(i + 1), null);
                steps.add(page(family, parent, 1, records));
                JsonNode[] replay = new JsonNode[mode.equals("changed-length") ? 6 : 5];
                for (int i = 0; i < 5; i++) replay[i] = records[i].deepCopy();
                if (mode.equals("changed-prefix"))
                    ((ObjectNode) replay[0]).put("marker", "changed");
                if (mode.equals("changed-suffix"))
                    ((ObjectNode) replay[4]).put("marker", "changed");
                if (mode.equals("changed-order")) {
                    JsonNode swap = replay[0];
                    replay[0] = replay[1];
                    replay[1] = swap;
                }
                if (mode.equals("changed-length")) replay[5] = record("members", "6", null);
                if (mode.equals("reordered-object")) {
                    ObjectNode reordered =
                            JSON.createObjectNode()
                                    .put("marker", "synthetic-response-record")
                                    .put("id", 1);
                    reordered.setAll((ObjectNode) replay[0]);
                    replay[0] = reordered;
                }
                steps.add(page(family, parent, 1, replay));
                if (history) steps.add(page(family, parent, 2));
            }
            program(s.name, steps);
            success(engine.probe(mode));
            consumed(s.name, steps.size());
        }
    }

    private static String expectedIdentity(String family, String value) {
        return family.endsWith("histories") || family.equals("bundles") || family.equals("carts")
                ? null
                : value;
    }

    private static ObjectNode record(String family, String id, String sequence) throws Exception {
        ObjectNode row =
                (ObjectNode)
                        JSON.readTree(
                                "{\"marker\":\"synthetic-response-record\",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"}");
        if (family.equals("inventories")
                || family.equals("assets")
                || family.equals("checked_out_assets")
                || family.equals("asset_stocks")) row.put("identifier", id);
        else row.set("id", JSON.readTree(id));
        if (sequence != null) row.set("sequence_num", JSON.readTree(sequence));
        return row;
    }

    private static ObjectNode history(String updated, int number) {
        return JSON.createObjectNode()
                .put("updated_at", updated)
                .put("entry", number)
                .put("marker", "synthetic-response-record")
                .putNull("nullable");
    }

    private static ObjectNode page(String family, String parent, int number, JsonNode... rows) {
        String path, field, wrapper = null;
        switch (family) {
            case "inventories":
                path = "/inventory.api";
                field = "assets";
                break;
            case "assets":
                path = "/assets.api";
                field = "assets";
                break;
            case "checked_out_assets":
                path = "/assets/filter.api";
                field = "assets";
                break;
            case "asset_stocks":
                path = "/stock_assets.api";
                field = "assets";
                break;
            case "members":
                path = "/members.api";
                field = "members";
                break;
            case "locations":
                path = "/locations/get_line_item_locations.api";
                field = "locations";
                break;
            case "groups":
                path = "/assets/classification_view.api";
                field = "groups";
                wrapper = "group";
                break;
            case "subgroups":
                path = "/groups/get_sub_groups.api";
                field = "sub_groups";
                break;
            case "vendors":
                path = "/assets/vendors.api";
                field = "vendors";
                wrapper = "vendor";
                break;
            case "labels":
                path = "/print_label_templates.api";
                field = "print_label_templates";
                break;
            case "custom_fields":
                path = "/assets/custom_attributes.api";
                field = "custom_attributes";
                break;
            case "purchase_orders":
                path = "/purchase_orders.api";
                field = "purchase_orders";
                break;
            case "bundles":
                path = "/bundles.api";
                field = "bundles";
                break;
            case "carts":
                path = "/baskets.api";
                field = "baskets";
                break;
            case "inventory_histories":
                path = "/inventory/" + parent + "/history.api";
                field = "history";
                break;
            case "asset_histories":
                path = "/assets/" + parent + "/history_paginate.api";
                field = "history";
                break;
            case "asset_stock_histories":
                path = "/stock_assets/" + parent + "/history.api";
                field = "history";
                break;
            default:
                throw new IllegalArgumentException(family);
        }
        ObjectNode response = JSON.createObjectNode();
        ArrayNode array = response.putArray(field);
        for (JsonNode row : rows) {
            if (wrapper == null) array.add(row);
            else {
                ObjectNode nested = JSON.createObjectNode();
                nested.set(wrapper, row);
                array.add(nested);
            }
        }
        ObjectNode step =
                JSON.createObjectNode().put("path", path).put("response", response.toString());
        ObjectNode query = step.putObject("query").put("page", Integer.toString(number));
        if (List.of("inventories", "assets", "checked_out_assets", "asset_stocks").contains(family))
            query.put("show_image_urls", "true")
                    .put("show_document_urls", "true")
                    .put("include_custom_fields", "true")
                    .put("show_document_details", "true");
        if (family.equals("checked_out_assets")) query.put("status", "checked_out");
        if (List.of("members", "locations", "vendors").contains(family))
            query.put("include_custom_fields", "true");
        if (family.equals("locations")) query.put("status", "all");
        if (family.equals("groups")) query.put("show_document_details", "true");
        return step;
    }

    private static JsonNode expected(String family, String parent, String identity, JsonNode raw) {
        ObjectNode row = JSON.createObjectNode().put("resource", family);
        if (parent == null) row.putNull("parent_sequence_num");
        else row.put("parent_sequence_num", parent);
        if (identity == null) row.putNull("record_id");
        else row.put("record_id", identity);
        row.set("record", raw);
        return row;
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
        return settings.runJob(engine, jobId(), false);
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(EZOfficeInventoryPeer.SECRET), "native API key leaked");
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
                                EZOfficeInventoryPeer.PASSWORD,
                                "-keypass",
                                EZOfficeInventoryPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EZOfficeInventoryPeer.PASSWORD.toCharArray());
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
     * Supplies tenant/resource/history settings and finite native page/parent budgets.
     *
     * <p>Synthetic API keys are passed as individual command arguments.
     */
    private static final class Settings {
        final String name;
        String resources = "members",
                trust = EZOfficeInventoryIT.trust,
                config = "/ezofficeinventory.conf",
                start = FIRST,
                end = LAST,
                zone = "UTC",
                tenant = "synthetic",
                override;
        Object overrideValue;
        int pages = 10000,
                parents = 10000,
                rows = 20000,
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
            String marker = "EZOfficeInventory {}";
            if (!document.contains(marker)) {
                throw new IOException("Missing EZOfficeInventory source in " + config);
            }
            Path job =
                    Files.createTempFile(template.getParent(), "ezofficeinventory-job-", ".conf");
            try {
                Files.writeString(job, document.replace(marker, "EZOfficeInventory " + source()));
                String resource = "/" + job.getFileName();
                String[] variables = {
                    "api.output=" + name, "api.api_key=" + EZOfficeInventoryPeer.SECRET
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
                            .put("plugin_output", "ezofficeinventory_rows")
                            .put("api_key", "${api.api_key}")
                            .put("subdomain", tenant)
                            .put("start_date", start)
                            .put("history_timezone", zone)
                            .put("tls_trust_certificate", trust)
                            .put("max_pages_per_resource", pages)
                            .put("max_parents", parents)
                            .put("max_rows_per_response", rows)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (end != null) source.put("end_date", end);
            if (resources != null) {
                ArrayNode selected = source.putArray("resources");
                for (String value : resources.split(",")) selected.add(value);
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
        private static final String PEER = "/tmp/ezofficeinventory-peer";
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
            container.withExtraHost(EZOfficeInventoryPeer.HOST, "127.0.0.1");
            container.withExtraHost("ezofficeinventory-trap.invalid", "127.0.0.1");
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
                stage(container, EZOfficeInventoryPeer.class);
                stage(container, EZOfficeInventoryRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java EZOfficeInventory fixture", failure);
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
                    EZOfficeInventoryPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/ezofficeinventory.conf",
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
                    EZOfficeInventoryRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/ezofficeinventory-" + name;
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
