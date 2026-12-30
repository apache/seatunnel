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
package org.apache.seatunnel.e2e.connector.easypost;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.easypost.EasyPostRecoveryProbe;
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
 * Verifies all native EasyPost list resources through the real Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify both cursor directions, administrative export and
 * fingerprinted snapshot recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EasyPostIT extends TestSuiteBase {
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
        trust = identity("trusted", EasyPostPeer.HOST);
        wrongTrust = identity("untrusted", EasyPostPeer.HOST);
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

    private static final String START = "2026-02-01T00:00:00Z";
    private static final String END = "2026-02-02T00:00:00Z";
    private static final String LEAK = "synthetic-private-response-value";
    private static final String ADDRESS =
            "{\"id\":\"adr_first\",\"object\":\"Address\",\"street1\":\"雪道\","
                    + "\"precision\":{\"mass\":123456789012345678.123456789,\"size\":9223372036854775808}}";
    private static final String TRACKER =
            "{\"id\":\"trk_first\",\"object\":\"Tracker\",\"updated_at\":\"2026-02-01T00:00:00Z\","
                    + "\"tracking_details\":[{\"message\":\"Out for delivery\",\"tracking_location\":null}]}";
    private static final String METADATA =
            "{\"name\":\"uspsbyoca\",\"service_levels\":[{\"name\":\"First\",\"max_weight\":13}],"
                    + "\"predefined_packages\":[],\"supported_features\":[{\"supported\":true}]}";
    private static final String WEBHOOK =
            "{\"id\":\"hook_first\",\"object\":\"Webhook\",\"mode\":\"test\","
                    + "\"created_at\":\"2026-02-01T00:00:00Z\",\"disabled_at\":null,"
                    + "\"url\":\"https://u:"
                    + LEAK
                    + "@webhook.test:9443/"
                    + LEAK
                    + "?auth="
                    + LEAK
                    + "\",\"custom_headers\":[{\"name\":\"Authorization\",\"value\":\""
                    + LEAK
                    + "\"}],\"webhook_secret\":\""
                    + LEAK
                    + "\"}";
    private static final String CHILD =
            "{\"id\":\"user_child\",\"object\":\"User\",\"parent_id\":\"user_parent\","
                    + "\"name\":\"国际集运\",\"phone_number\":null,\"verified\":true,"
                    + "\"created_at\":\"2026-02-01T00:00:00Z\",\"api_keys\":[{\"key\":\""
                    + LEAK
                    + "\"}]}";
    private static final String CARRIER =
            "{\"id\":\"ca_live\",\"object\":\"CarrierAccount\",\"type\":\"DhlEcsAccount\","
                    + "\"reference\":\"Pacific\",\"billing_type\":\"carrier\","
                    + "\"clone\":false,\"updated_at\":\"2026-02-01T00:00:00Z\","
                    + "\"credentials\":{\"password\":\""
                    + LEAK
                    + "\"},"
                    + "\"test_credentials\":{\"password\":\""
                    + LEAK
                    + "\"},"
                    + "\"fields\":{\"credentials\":{\"secret\":{\"value\":\""
                    + LEAK
                    + "\"}}}}";
    private static final String KEY =
            "{\"id\":\"ak_test\",\"object\":\"ApiKey\",\"active\":false,\"mode\":\"test\","
                    + "\"created_at\":\"2026-02-01T00:00:00Z\",\"key\":\""
                    + LEAK
                    + "\","
                    + "\"extra\":{\"value\":\""
                    + LEAK
                    + "\"}}";
    private static final String KEY_INVENTORY =
            "{\"id\":\"user_parent\",\"keys\":["
                    + KEY
                    + "],"
                    + "\"children\":[{\"id\":\"user_child\",\"keys\":[],\"children\":["
                    + "{\"id\":\"user_grandchild\",\"keys\":[],\"children\":[]}]}]}";
    private static final String SAFE_WEBHOOK =
            "{\"id\":\"hook_first\",\"object\":\"Webhook\",\"mode\":\"test\","
                    + "\"created_at\":\"2026-02-01T00:00:00Z\",\"disabled_at\":null,"
                    + "\"url_origin\":\"https://webhook.test:9443\"}";
    private static final String SAFE_CHILD =
            "{\"id\":\"user_child\",\"object\":\"User\",\"parent_id\":\"user_parent\","
                    + "\"name\":\"国际集运\",\"phone_number\":null,\"verified\":true,"
                    + "\"created_at\":\"2026-02-01T00:00:00Z\"}";
    private static final String SAFE_CARRIER =
            "{\"id\":\"ca_live\",\"object\":\"CarrierAccount\",\"type\":\"DhlEcsAccount\","
                    + "\"reference\":\"Pacific\",\"billing_type\":\"carrier\","
                    + "\"clone\":false,\"updated_at\":\"2026-02-01T00:00:00Z\"}";
    private static final String SAFE_ROOT =
            "{\"id\":\"user_parent\",\"parent_id\":null,\"keys\":["
                    + "{\"id\":\"ak_test\",\"object\":\"ApiKey\",\"active\":false,\"mode\":\"test\","
                    + "\"created_at\":\"2026-02-01T00:00:00Z\"}]}";

    @Test
    void readsAllNineResourcesUsingExactWireShapesAndSafeDefaultPayloads() throws Exception {
        Settings s =
                timed(
                        "all-nine",
                        "batches,addresses,trackers,metadata_carriers,end_shippers,webhooks,"
                                + "users_children,carrier_accounts,api_keys");
        String batch = batch("batch_first", START);
        String shipper = "{\"id\":\"es_first\",\"object\":\"EndShipper\",\"zip\":\"00102\"}";
        program(
                s.name,
                List.of(
                        page("/v2/batches", "batches", 100, null, false, batch),
                        addresses(ADDRESS),
                        page("/v2/trackers", "trackers", 100, null, false, TRACKER),
                        envelope("/v2/metadata/carriers", "carriers", METADATA),
                        page("/v2/end_shippers", "end_shippers", 100, null, false, shipper),
                        envelope("/v2/webhooks", "webhooks", WEBHOOK),
                        page("/v2/users/children", "children", 100, null, false, CHILD),
                        step("/v2/carrier_accounts", "[" + CARRIER + "]"),
                        step("/v2/api_keys", KEY_INVENTORY)));
        Container.ExecResult result = run(s);
        success(result);
        assertQuiet(result);
        consumed(s.name, 9);
        assertRows(
                s.name,
                List.of(
                        expected("batches", "batch_first", START, batch),
                        expected("addresses", "adr_first", null, ADDRESS),
                        expected("trackers", "trk_first", START, TRACKER),
                        expected("metadata_carriers", "uspsbyoca", null, METADATA),
                        expected("end_shippers", "es_first", null, shipper),
                        expected("webhooks", "hook_first", START, SAFE_WEBHOOK),
                        expected("users_children", "user_child", START, SAFE_CHILD),
                        expected("carrier_accounts", "ca_live", START, SAFE_CARRIER),
                        expected("api_keys", "user_parent", null, SAFE_ROOT),
                        expected(
                                "api_keys",
                                "user_child",
                                null,
                                "{\"id\":\"user_child\",\"parent_id\":\"user_parent\",\"keys\":[]}"),
                        expected(
                                "api_keys",
                                "user_grandchild",
                                null,
                                "{\"id\":\"user_grandchild\",\"parent_id\":\"user_child\",\"keys\":[]}")));
        assertFalse(String.join("\n", engine.rows(s.name)).contains(LEAK));
    }

    @Test
    void explicitlyExportsExactFullAdministrativeObjectsAndTheOriginalOwnerTree() throws Exception {
        Settings s = timed("sensitive-opt-in", "webhooks,users_children,carrier_accounts,api_keys");
        s.includeSensitive = true;
        program(
                s.name,
                List.of(
                        envelope("/v2/webhooks", "webhooks", WEBHOOK),
                        page("/v2/users/children", "children", 100, null, false, CHILD),
                        step("/v2/carrier_accounts", "[" + CARRIER + "]"),
                        step("/v2/api_keys", KEY_INVENTORY)));
        Container.ExecResult result = run(s);
        success(result);
        assertQuiet(result);
        consumed(s.name, 4);
        assertRows(
                s.name,
                List.of(
                        expected("webhooks", "hook_first", START, WEBHOOK),
                        expected("users_children", "user_child", START, CHILD),
                        expected("carrier_accounts", "ca_live", START, CARRIER),
                        expected("api_keys", "user_parent", null, KEY_INVENTORY)));
    }

    @Test
    void usesNativeBeforeAndAfterCursorsOnAllFiveListEndpoints() throws Exception {
        Settings s =
                timed(
                        "cursor-directions",
                        "batches,addresses,trackers,end_shippers,users_children");
        s.pageSize = 2;
        String secondBatch = batch("batch_prior", END);
        String secondTracking = TRACKER.replace("trk_first", "trk_prior");
        String secondChild = CHILD.replace("user_child", "user_next");
        String shipperA = "{\"id\":\"es_first\"}";
        String shipperB = "{\"id\":\"es_next\"}";
        String addressB = "{\"id\":\"adr_prior\"}";
        program(
                s.name,
                List.of(
                        page("/v2/batches", "batches", 2, null, true, batch("batch_first", START)),
                        page(
                                "/v2/batches",
                                "batches",
                                2,
                                "before_id=batch_first",
                                false,
                                secondBatch),
                        page("/v2/addresses", "addresses", 2, null, true, ADDRESS),
                        page(
                                "/v2/addresses",
                                "addresses",
                                2,
                                "before_id=adr_first",
                                false,
                                addressB),
                        page("/v2/trackers", "trackers", 2, null, true, TRACKER),
                        page(
                                "/v2/trackers",
                                "trackers",
                                2,
                                "before_id=trk_first",
                                false,
                                secondTracking),
                        page("/v2/end_shippers", "end_shippers", 2, null, true, shipperA),
                        page(
                                "/v2/end_shippers",
                                "end_shippers",
                                2,
                                "after_id=es_first",
                                false,
                                shipperB),
                        page("/v2/users/children", "children", 2, null, true, CHILD),
                        page(
                                "/v2/users/children",
                                "children",
                                2,
                                "after_id=user_child",
                                false,
                                secondChild)));
        success(run(s));
        consumed(s.name, 10);
        assertRows(
                s.name,
                List.of(
                        expected("batches", "batch_first", START, batch("batch_first", START)),
                        expected("batches", "batch_prior", END, secondBatch),
                        expected("addresses", "adr_first", null, ADDRESS),
                        expected("addresses", "adr_prior", null, addressB),
                        expected("trackers", "trk_first", START, TRACKER),
                        expected("trackers", "trk_prior", START, secondTracking),
                        expected("end_shippers", "es_first", null, shipperA),
                        expected("end_shippers", "es_next", null, shipperB),
                        expected("users_children", "user_child", START, SAFE_CHILD),
                        expected(
                                "users_children",
                                "user_next",
                                START,
                                SAFE_CHILD.replace("user_child", "user_next"))));
    }

    @Test
    void filtersInclusiveNanosecondsUsingRawCursorEvenAcrossAnEntirelyFilteredPage()
            throws Exception {
        Settings s = timed("date-window", "batches");
        s.start = "2026-02-01T01:00:00.000000001+01:00";
        s.end = "2026-02-01T00:00:00.000000003Z";
        s.pageSize = 2;
        String lower = batch("batch_lower", s.start);
        String upper = batch("batch_upper", s.end);
        program(
                s.name,
                List.of(
                        page(
                                "/v2/batches",
                                "batches",
                                2,
                                null,
                                true,
                                batch("batch_new", "2026-02-01T00:00:00.000000004Z"),
                                batch("batch_old", START)),
                        page(
                                "/v2/batches",
                                "batches",
                                2,
                                "before_id=batch_old",
                                true,
                                lower,
                                upper),
                        page("/v2/batches", "batches", 2, "before_id=batch_upper", false)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("batches", "batch_lower", "2026-02-01T00:00:00.000000001Z", lower),
                        expected("batches", "batch_upper", s.end, upper)));
    }

    @Test
    void preservesUntimedCarrierInventoryAndFiltersReportedUpdates() throws Exception {
        Settings s = timed("carrier-times", "carrier_accounts");
        String unknown =
                "{\"id\":\"ca_untimed\",\"object\":\"CarrierAccount\",\"type\":\"UspsAccount\"}";
        String newer =
                CARRIER.replace("ca_live", "ca_future").replace(START, "2026-02-03T00:00:00Z");
        program(
                s.name,
                List.of(
                        step(
                                "/v2/carrier_accounts",
                                "[" + unknown + "," + newer + "," + CARRIER + "]")));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name,
                List.of(
                        expected("carrier_accounts", "ca_untimed", null, unknown),
                        expected("carrier_accounts", "ca_live", START, SAFE_CARRIER)));
    }

    @Test
    void completesEmptyListsAndEmitsAnOwnerWithAnEmptyKeyInventory() throws Exception {
        Settings s =
                timed(
                        "empty-lists",
                        "webhooks,addresses,metadata_carriers,users_children,carrier_accounts,api_keys");
        program(
                s.name,
                List.of(
                        envelope("/v2/webhooks", "webhooks"),
                        addresses(),
                        envelope("/v2/metadata/carriers", "carriers"),
                        page("/v2/users/children", "children", 100, null, false),
                        step("/v2/carrier_accounts", "[]"),
                        step(
                                "/v2/api_keys",
                                "{\"id\":\"user_parent\",\"keys\":[],\"children\":[]}")));
        success(run(s));
        consumed(s.name, 6);
        assertRows(
                s.name,
                List.of(
                        expected(
                                "api_keys",
                                "user_parent",
                                null,
                                "{\"id\":\"user_parent\",\"parent_id\":null,\"keys\":[]}")));
    }

    @Test
    void rejectsMalformedNativeListsPaginationAndIdentifiersBeforePublishing() throws Exception {
        String[] bodies = {
            "[]",
            "{\"addresses\":[]}",
            "{\"addresses\":[],\"has_more\":\"false\"}",
            "{\"addresses\":[],\"has_more\":true}",
            "{\"addresses\":[{\"id\":\"adr_dup\"},{\"id\":\"adr_dup\"}],\"has_more\":false}",
            "{\"addresses\":[{\"id\":\"adr_bad/secret\"}],\"has_more\":false}",
            "{\"addresses\":[1],\"has_more\":false}",
            "{\"addresses\":[{\"id\":\"adr_a\"},{\"id\":\"adr_b\"},{\"id\":\"adr_c\"}],\"has_more\":false}",
            "{\"error\":{\"message\":\"private-provider-message\"},\"addresses\":[],\"has_more\":false}",
            "{\"addresses\":[],\"addresses\":[],\"has_more\":false}",
            "{\"addresses\":[],\"has_more\":false}{}"
        };
        String[] diagnostics = {
            "has_more",
            "has_more",
            "has_more",
            "empty continuation",
            "duplicate native",
            "identifier",
            "record object",
            "page size",
            "provider returned an error",
            "invalid UTF-8 JSON",
            "invalid UTF-8 JSON"
        };
        for (int i = 0; i < bodies.length; i++) {
            Settings s = new Settings("body-shape-" + i);
            s.pageSize = 2;
            fails(
                    s,
                    List.of(step("/v2/addresses", bodies[i]).put("query", "page_size=2")),
                    diagnostics[i]);
        }
        Settings badCarrier = timed("carrier-wrong-envelope", "carrier_accounts");
        fails(
                badCarrier,
                List.of(envelope("/v2/carrier_accounts", "carrier_accounts", CARRIER)),
                "record list");
        Settings unexpected = timed("webhook-unexpected-continuation", "webhooks");
        fails(
                unexpected,
                List.of(step("/v2/webhooks", "{\"webhooks\":[],\"has_more\":true}")),
                "unexpected continuation");
    }

    @Test
    void rejectsWrongAdministrativeScalarTypesAndInvalidKeyTreesWithoutLeakingResponses()
            throws Exception {
        Settings webhook = timed("invalid-webhook", "webhooks");
        fails(
                webhook,
                List.of(
                        envelope(
                                "/v2/webhooks",
                                "webhooks",
                                WEBHOOK.replace("https://", "file://"))),
                "invalid webhook URL");
        Settings user = timed("invalid-user", "users_children");
        fails(
                user,
                List.of(
                        page(
                                "/v2/users/children",
                                "children",
                                100,
                                null,
                                false,
                                CHILD.replace(
                                        "\"verified\":true",
                                        "\"verified\":{\"token\":\"" + LEAK + "\"}"))),
                "metadata field verified");
        Settings carrier = timed("invalid-carrier-date", "carrier_accounts");
        fails(
                carrier,
                List.of(step("/v2/carrier_accounts", "[" + CARRIER.replace(START, LEAK) + "]")),
                "provider timestamp");
        String nested = "{\"id\":\"user_leaf\",\"keys\":[],\"children\":[]}";
        for (int i = 0; i < 17; i++) {
            nested = "{\"id\":\"user_child" + i + "\",\"keys\":[],\"children\":[" + nested + "]}";
        }
        List<String> inventories =
                List.of(
                        "{\"id\":\"user_parent\",\"keys\":{},\"children\":[]}",
                        KEY_INVENTORY.replace("user_grandchild", "user_parent"),
                        "{\"id\":\"user_parent\",\"keys\":["
                                + KEY
                                + ","
                                + KEY
                                + "],\"children\":[]}",
                        KEY_INVENTORY.replace("\"active\":false", "\"active\":\"false\""),
                        KEY_INVENTORY.replace("\"mode\":\"test\"", "\"mode\":\"other\""),
                        nested);
        List<String> diagnostics =
                List.of(
                        "keys array",
                        "duplicate key owner",
                        "duplicate API key",
                        "key status",
                        "administrative mode",
                        "owner depth");
        for (int i = 0; i < inventories.size(); i++) {
            Settings s = new Settings("key-shape-" + i, "api_keys");
            s.includeSensitive = i == 2;
            fails(s, List.of(step("/v2/api_keys", inventories.get(i))), diagnostics.get(i));
        }
    }

    @Test
    void rejectsAdjacentOverlapLongerCursorCyclesAndLogicalRequestExhaustion() throws Exception {
        Settings overlap = new Settings("page-overlap");
        failsAfterPriorPage(
                overlap,
                List.of(
                        page("/v2/addresses", "addresses", 100, null, true, ADDRESS),
                        page(
                                "/v2/addresses",
                                "addresses",
                                100,
                                "before_id=adr_first",
                                false,
                                ADDRESS)),
                "overlapping page");
        Settings cycle = new Settings("cursor-cycle");
        String middle = "{\"id\":\"adr_middle\"}";
        failsAfterPriorPage(
                cycle,
                List.of(
                        page("/v2/addresses", "addresses", 100, null, true, ADDRESS),
                        page(
                                "/v2/addresses",
                                "addresses",
                                100,
                                "before_id=adr_first",
                                true,
                                middle),
                        page(
                                "/v2/addresses",
                                "addresses",
                                100,
                                "before_id=adr_middle",
                                true,
                                ADDRESS)),
                "pagination cursor repeated");
        Settings budget = new Settings("request-budget");
        budget.limit = 1;
        failsAfterPriorPage(
                budget,
                List.of(page("/v2/addresses", "addresses", 100, null, true, ADDRESS)),
                "max_requests exhausted");
    }

    @Test
    void enforcesDecodedSizeMimeAndIntegrityWithoutRetryingBrokenSuccess() throws Exception {
        Settings gzip = new Settings("gzip-ok");
        program(gzip.name, List.of(addresses(ADDRESS).put("mode", "gzip")));
        success(run(gzip));
        consumed(gzip.name, 1);
        assertRows(gzip.name, List.of(expected("addresses", "adr_first", null, ADDRESS)));
        for (String mode : List.of("plain", "gzip", "bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("decode-" + mode);
            s.bytes = 1024;
            s.attempts = 3;
            boolean oversized = mode.equals("plain") || mode.equals("gzip");
            String row =
                    oversized
                            ? "{\"id\":\"adr_first\",\"name\":\"" + "数".repeat(400) + "\"}"
                            : ADDRESS;
            fails(
                    s,
                    List.of(addresses(row).put("mode", mode)),
                    oversized ? "max_response_bytes" : "complete HTTPS response body");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1")) {
            Settings s = new Settings("mime-" + mime.hashCode());
            fails(s, List.of(addresses(ADDRESS).put("mime", mime)), "Content-Type");
        }
        fails(
                new Settings("unsupported-encoding"),
                List.of(addresses(ADDRESS).put("encoding", "br")),
                "unsupported response compression");
        fails(
                new Settings("wrong-utf8"),
                List.of(
                        addresses()
                                .put(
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
                "invalid UTF-8 JSON response");
    }

    @Test
    void honorsRetryAfterAndUsesBoundedExponentialDelayWhenItIsAbsent() throws Exception {
        for (String mode : List.of("seconds", "date", "503-zero", "disconnect", "missing")) {
            Settings s = new Settings("retry-" + mode);
            s.attempts = 2;
            ObjectNode first = addresses().put("response", "private-provider-message");
            if (mode.equals("seconds")) first.put("status", 429).put("Retry-After", "2");
            if (mode.equals("date")) first.put("status", 429).put("retry_after_date_seconds", 3);
            if (mode.equals("503-zero")) first.put("status", 503).put("Retry-After", "0");
            if (mode.equals("disconnect")) first.put("mode", "disconnect");
            if (mode.equals("missing")) first.put("status", 429);
            program(s.name, List.of(first, addresses(ADDRESS)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, List.of(expected("addresses", "adr_first", null, ADDRESS)));
            delayAtLeast(s.name, mode.equals("date") || mode.equals("seconds") ? 1900 : 950);
        }
        Settings longWait = new Settings("quota-too-long");
        longWait.attempts = 2;
        longWait.timeout = 2500;
        fails(
                longWait,
                List.of(addresses().put("status", 429).put("Retry-After", "3600")),
                "retry delay exceeds request deadline");
        Settings malformed = new Settings("invalid-quota-timing");
        malformed.attempts = 2;
        fails(
                malformed,
                List.of(addresses().put("status", 429).put("Retry-After", "soon")),
                "invalid Retry-After");
    }

    @Test
    void pacesConsecutiveRequestsAndStopsOnAccessDenialPermanentErrorsAndRedirect()
            throws Exception {
        Settings paced = new Settings("paced", "addresses,metadata_carriers");
        paced.spacing = 350;
        program(paced.name, List.of(addresses(), envelope("/v2/metadata/carriers", "carriers")));
        success(run(paced));
        consumed(paced.name, 2);
        delayAtLeast(paced.name, 325);
        assertRows(paced.name, List.of());
        for (int code : List.of(401, 403, 404, 422, 302)) {
            Settings s = new Settings("permanent-" + code);
            s.attempts = 3;
            ObjectNode rejected =
                    addresses().put("status", code).put("response", "private-provider-message");
            if (code == 302) rejected.put("mode", "redirect");
            fails(s, List.of(rejected), "HTTP " + code);
        }
        for (String resource : List.of("carrier_accounts", "api_keys", "users_children")) {
            Settings s =
                    resource.equals("api_keys")
                            ? new Settings("denied-api-keys", resource)
                            : timed("denied-" + resource, resource);
            s.attempts = 3;
            ObjectNode denied =
                    resource.equals("users_children")
                            ? page("/v2/users/children", "children", 100, null, false)
                            : step("/v2/" + resource, "");
            fails(
                    s,
                    List.of(denied.put("status", 403).put("response", LEAK)),
                    "access denied (HTTP 403)");
        }
    }

    @Test
    void rejectsInvalidConfigurationAndWrongTlsIdentityBeforeSendingAuthentication()
            throws Exception {
        Object[][] overrides = {
            {"token", "prefix:invalid"},
            {"endpoint", "http://easypost-fixture.invalid"},
            {"endpoint", "https://user:example@easypost-fixture.invalid"},
            {"endpoint", "https://easypost-fixture.invalid/v2"},
            {"trust_certificate", "invalid-pem"},
            {"page_size", 101},
            {"max_requests", 0},
            {"max_attempts", 0},
            {"request_timeout_ms", 99},
            {"max_response_bytes", 1023},
            {"min_request_interval_ms", -1},
            {"include_sensitive_fields", true}
        };
        for (int i = 0; i < overrides.length; i++) {
            Settings s = new Settings("invalid-option-" + i);
            s.override = overrides[i][0].toString();
            s.value = overrides[i][1];
            fails(s, List.of(), s.override);
        }
        fails(new Settings("duplicate-selection", "addresses,addresses"), List.of(), "resources");
        fails(new Settings("missing-selection", null), List.of(), "resources");
        fails(new Settings("unknown-resource", "shipments"), List.of(), "resources");
        fails(new Settings("missing-start", "batches"), List.of(), "start_date");
        Settings badStart = timed("local-start", "batches");
        badStart.start = "2026-02-01T00:00:00";
        fails(badStart, List.of(), "start_date");
        Settings swapped = timed("reversed-range", "batches");
        swapped.end = "2026-01-31T00:00:00Z";
        fails(swapped, List.of(), "end_date");
        Settings noTrust = new Settings("custom-without-trust");
        noTrust.trust = null;
        fails(noTrust, List.of(), "trust_certificate");
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "TLS certificate or hostname validation failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "TLS certificate or hostname validation failed");
        selectIdentity("trusted");
    }

    @Test
    void cancelsBlockedBodyAndExpiresTrickleWithoutAnotherRequest() throws Exception {
        Settings deadline = new Settings("deadline");
        deadline.timeout = 1500;
        deadline.attempts = 3;
        fails(
                deadline,
                List.of(addresses().put("response", "{").put("mode", "trickle")),
                "request");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));
        Settings s = new Settings("cancel");
        program(s.name, List.of(addresses(ADDRESS).put("mode", "partial")));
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
            consumed(s.name, 1);
            assertRows(s.name, List.of());
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresTheNextResourceWithoutRefetchingTheCompletedListing() throws Exception {
        Settings s = new Settings("resource-boundary", "addresses,metadata_carriers");
        ObjectNode carrier = envelope("/v2/metadata/carriers", "carriers", METADATA);
        String id =
                saveBlocked(
                        s, List.of(addresses(ADDRESS), carrier.deepCopy().put("mode", "partial")));
        assertRows(s.name, List.of(expected("addresses", "adr_first", null, ADDRESS)));
        program("resource-restored", List.of(carrier));
        success(s.runJob(engine, id, true));
        consumed("resource-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("addresses", "adr_first", null, ADDRESS),
                        expected("metadata_carriers", "uspsbyoca", null, METADATA)));
    }

    @Test
    void restoresAnAfterCursorAndPublishesOnlyTheSecondChildPage() throws Exception {
        Settings s = timed("cursor-boundary", "users_children");
        s.pageSize = 1;
        String second = CHILD.replace("user_child", "user_next");
        ObjectNode next =
                page("/v2/users/children", "children", 1, "after_id=user_child", false, second);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("/v2/users/children", "children", 1, null, true, CHILD),
                                next.deepCopy().put("mode", "partial")));
        assertRows(s.name, List.of(expected("users_children", "user_child", START, SAFE_CHILD)));
        program("cursor-restored", List.of(next));
        success(s.runJob(engine, id, true));
        consumed("cursor-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("users_children", "user_child", START, SAFE_CHILD),
                        expected(
                                "users_children",
                                "user_next",
                                START,
                                SAFE_CHILD.replace("user_child", "user_next"))));
    }

    @Test
    void rejectsASensitiveModeChangeWhenRestoringAnActualSavepoint() throws Exception {
        Settings s = timed("scope-original", "webhooks");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                envelope("/v2/webhooks", "webhooks", WEBHOOK)
                                        .put("mode", "partial")));
        s.includeSensitive = true;
        program("scope-changed", List.of());
        Container.ExecResult result = s.runJob(engine, id, true);
        assertNotEquals(0, result.getExitCode(), result.getStdout());
        assertTrue(
                (result.getStdout() + result.getStderr()).contains("read scope changed"),
                result.getStdout());
        assertQuiet(result);
        consumed("scope-changed", 0);
        assertRows(s.name, List.of());
    }

    @Test
    void restoresTerminalSourceWithNoRequestAndNoRepeatedRow() throws Exception {
        Settings s = new Settings("terminal");
        s.config = "/easypost-terminal.conf";
        program(s.name, List.of(addresses(ADDRESS)));
        String id = jobId();
        List<JsonNode> one = List.of(expected("addresses", "adr_first", null, ADDRESS));
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, one));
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
        Future<Container.ExecResult> resumed = tasks.submit(() -> s.runJob(engine, id, true));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, one);
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void checksPackagedPagePrefixReplayIncludingFilteredAndSecretOnlyChanges() throws Exception {
        List<String> items = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            items.add(batch("batch_" + i, START));
        }
        items.add(batch("batch_filtered", "2026-01-01T00:00:00Z"));
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "reordered-array",
                        "changed-filtered",
                        "secret-only",
                        "zero")) {
            String name = "probe-" + mode;
            if (mode.equals("zero")) {
                program(name, List.of());
                success(engine.probe(mode));
                consumed(name, 0);
                continue;
            }
            if (mode.equals("secret-only")) {
                List<String> webhooks = new ArrayList<>();
                for (int i = 0; i < 33; i++) {
                    webhooks.add(WEBHOOK.replace("hook_first", "hook_" + i));
                }
                String[] initial = webhooks.toArray(new String[0]);
                webhooks.set(0, webhooks.get(0).replace(LEAK, "different-secret"));
                program(
                        name,
                        List.of(
                                envelope("/v2/webhooks", "webhooks", initial),
                                envelope(
                                        "/v2/webhooks",
                                        "webhooks",
                                        webhooks.toArray(new String[0]))));
            } else {
                List<String> replay = new ArrayList<>(items);
                if (mode.equals("changed-prefix")) replay.set(0, batch("batch_0", END));
                if (mode.equals("changed-suffix")) replay.set(32, batch("batch_32", END));
                if (mode.equals("changed-filtered"))
                    replay.set(33, batch("batch_filtered", "2026-01-02T00:00:00Z"));
                if (mode.equals("reordered-array")) Collections.swap(replay, 0, 1);
                if (mode.equals("reordered-object"))
                    replay.set(
                            0,
                            "{\"marker\":\"fixture-payload\",\"updated_at\":\""
                                    + START
                                    + "\",\"id\":\"batch_0\"}");
                program(
                        name,
                        List.of(
                                page(
                                        "/v2/batches",
                                        "batches",
                                        100,
                                        null,
                                        false,
                                        items.toArray(new String[0])),
                                page(
                                        "/v2/batches",
                                        "batches",
                                        100,
                                        null,
                                        false,
                                        replay.toArray(new String[0]))));
            }
            success(engine.probe(mode));
            consumed(name, 2);
        }
    }

    private static Settings timed(String name, String resources) {
        Settings settings = new Settings(name, resources);
        settings.start = START;
        settings.end = END;
        return settings;
    }

    private static String batch(String id, String updated) {
        return "{\"id\":\""
                + id
                + "\",\"updated_at\":\""
                + updated
                + "\",\"marker\":\"fixture-payload\"}";
    }

    private static JsonNode expected(String resource, String id, String time, String payload)
            throws IOException {
        ObjectNode result =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("record_id", id)
                        .put("record_time", time);
        result.set("payload", JSON.readTree(payload));
        return result;
    }

    private static ObjectNode step(String path, String response) {
        return JSON.createObjectNode().put("path", path).put("response", response);
    }

    private static ObjectNode envelope(String path, String label, String... rows) {
        return step(path, "{\"" + label + "\":[" + String.join(",", rows) + "]}");
    }

    private static ObjectNode addresses(String... rows) {
        return page("/v2/addresses", "addresses", 100, null, false, rows);
    }

    private static ObjectNode page(
            String path, String label, int size, String cursor, boolean more, String... rows) {
        String response =
                "{\"" + label + "\":[" + String.join(",", rows) + "],\"has_more\":" + more + "}";
        return step(path, response)
                .put("query", "page_size=" + size + (cursor == null ? "" : "&" + cursor));
    }

    private void failsAfterPriorPage(Settings s, List<ObjectNode> steps, String reason)
            throws Exception {
        program(s.name, steps);
        Container.ExecResult result = run(s);
        final String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertQuiet(result);
        consumed(s.name, steps.size());
    }

    private static void assertQuiet(Container.ExecResult result) {
        String output = result.getStdout() + result.getStderr();
        assertFalse(output.contains(EasyPostPeer.SECRET), "client key leaked");
        String authorization =
                Base64.getEncoder()
                        .encodeToString(
                                (EasyPostPeer.SECRET + ":").getBytes(StandardCharsets.US_ASCII));
        assertFalse(output.contains(authorization), "Basic credentials leaked");
        assertFalse(output.contains(LEAK), "administrative secret leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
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
        return settings.runJob(engine, jobId(), false);
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertQuiet(result);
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
                                EasyPostPeer.PASSWORD,
                                "-keypass",
                                EasyPostPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EasyPostPeer.PASSWORD.toCharArray());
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
     * Builds the native source options for the real engine job.
     *
     * <p>Each scenario owns its response program and LocalFile destination.
     */
    private static final class Settings {
        final String name;
        String resources;
        String start;
        String end;
        boolean includeSensitive;
        String trust = EasyPostIT.trust;
        String config = "/easypost.conf";
        String override;
        Object value;
        int attempts = 1;
        int bytes = 16777216;
        int spacing = 0;
        int timeout = 60000;
        int pageSize = 100;
        int limit = 10000;

        Settings(String name) {
            this(name, "addresses");
        }

        Settings(String name, String resources) {
            this.name = name;
            this.resources = resources;
        }

        private Container.ExecResult runJob(Engine engine, String id, boolean restore)
                throws Exception {
            // The container discovers plugins before the CLI applies job variables.
            Path template = ContainerUtil.getResourcesFile(config).toPath();
            String document = Files.readString(template);
            String marker = "EasyPost {}";
            if (!document.contains(marker)) {
                throw new IOException("Missing EasyPost source in " + config);
            }
            Path job = Files.createTempFile(template.getParent(), "easypost-job-", ".conf");
            try {
                Files.writeString(job, document.replace(marker, "EasyPost " + source()));
                String resource = "/" + job.getFileName();
                String[] variables = {"api.output=" + name, "api.token=" + EasyPostPeer.SECRET};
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
                            .put("token", "${api.token}")
                            .put("endpoint", "https://" + EasyPostPeer.HOST)
                            .put("plugin_output", "easypost_rows")
                            .put("max_attempts", attempts)
                            .put("request_timeout_ms", timeout)
                            .put("max_response_bytes", bytes)
                            .put("min_request_interval_ms", spacing)
                            .put("page_size", pageSize)
                            .put("max_requests", limit);
            if (trust != null) source.put("trust_certificate", trust);
            if (start != null) source.put("start_date", start);
            if (end != null) source.put("end_date", end);
            if (includeSensitive) source.put("include_sensitive_fields", true);
            if (resources != null) {
                ArrayNode selected = source.putArray("resources");
                for (String resource : resources.split(",")) selected.add(resource);
            }
            if (override != null) {
                if (value instanceof Integer) source.put(override, (Integer) value);
                else if (value instanceof Boolean) source.put(override, (Boolean) value);
                else source.put(override, (String) value);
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
        private static final String PEER = "/tmp/easypost-peer";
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
            container.withExtraHost(EasyPostPeer.HOST, "127.0.0.1");
            container.withExtraHost("easypost-trap.invalid", "127.0.0.1");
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
                stage(container, EasyPostPeer.class);
                stage(container, EasyPostRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java EasyPost fixture", failure);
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
                    EasyPostPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/easypost.conf",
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
                    EasyPostRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/easypost-" + name;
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
