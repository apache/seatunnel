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
package org.apache.seatunnel.e2e.connector.customerio;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIORecoveryProbe;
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
import java.util.Locale;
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
 * Verifies native Customer.io reads and writes through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures validate each native request, response envelope, date interval and row
 * outcome alongside a transactional output file.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CustomerIOIT extends TestSuiteBase {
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
        trust =
                identity(
                        "trusted",
                        CustomerIOPeer.APP_US
                                + ",dns:"
                                + CustomerIOPeer.APP_EU
                                + ",dns:"
                                + CustomerIOPeer.TRACK_US
                                + ",dns:"
                                + CustomerIOPeer.TRACK_EU);
        wrongTrust =
                identity(
                        "untrusted",
                        CustomerIOPeer.APP_US
                                + ",dns:"
                                + CustomerIOPeer.APP_EU
                                + ",dns:"
                                + CustomerIOPeer.TRACK_US
                                + ",dns:"
                                + CustomerIOPeer.TRACK_EU);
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

    private static final long DAY = 86400L;
    private static final long FIRST = 1704067200L;
    private static final long END = 1704239999L;
    private static final String VALUE =
            "{\"id\":9,\"flag\":false,\"metric\":123456789012345678.123456789,\"nullable\":null}";
    private static final String KEY = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    private static final String TAIL = "tok +/?&雪";
    private static final String ENCODED_TAIL = "tok%20%2B%2F%3F%26%E9%9B%AA";

    @Test
    void readsAllTwentyOneOriginalAppResourcesThroughTheEngine() throws Exception {
        String[][] unpagedResources = {
            {"campaigns", "/v1/campaigns", "campaigns", "updated"},
            {"broadcasts", "/v1/broadcasts", "broadcasts", "updated"},
            {"transactional_messages", "/v1/transactional", "messages", "updated_at"},
            {"segments", "/v1/segments", "segments", "updated_at"},
            {"subscription_topics", "/v1/subscription_topics", "topics", ""},
            {"object_types", "/v1/object_types", "types", ""},
            {"workspaces", "/v1/workspaces", "workspaces", ""},
            {"collections", "/v1/collections", "collections", ""}
        };
        for (String[] entry : unpagedResources) {
            Settings s = unpaged("catalog-" + entry[0], entry[0]);
            String row = entry[3].isEmpty() ? VALUE : dated(VALUE, entry[3], FIRST);
            assertSearch(
                    s,
                    List.of(get(entry[1], null, collection(entry[2], null, row))),
                    project("9", null, entry[3].isEmpty() ? null : FIRST, row));
        }
        String snippet = "{\"name\":\"header/雪\",\"updated_at\":" + FIRST + ",\"value\":\"hello\"}";
        assertSearch(
                unpaged("catalog-snippets", "snippets"),
                List.of(get("/v1/snippets", null, collection("snippets", null, snippet))),
                project("header/雪", null, FIRST, snippet));
        String webhook =
                "{\"id\":5,\"endpoint\":\"https://user:password@callback.example.invalid:8443/hook?token=secret#private\",\"events\":[\"sent\"]}";
        String cleaned =
                "{\"id\":5,\"endpoint\":\"https://callback.example.invalid:8443/hook\",\"events\":[\"sent\"]}";
        assertSearch(
                unpaged("catalog-reporting-webhooks", "reporting_webhooks"),
                List.of(
                        get(
                                "/v1/reporting_webhooks",
                                null,
                                collection("reporting_webhooks", null, webhook))),
                project("5", null, null, cleaned));

        Settings s = new Settings("catalog-newsletters", "newsletters");
        String news = dated(VALUE, "updated", FIRST);
        assertSearch(
                s,
                List.of(get("/v1/newsletters", "limit=100", collection("newsletters", null, news))),
                project("9", null, FIRST, news));

        s = new Settings("catalog-senders", "sender_identities");
        String sender = "{\"id\":9,\"hidden\":true,\"phone\":null}";
        assertSearch(
                s,
                List.of(
                        get(
                                "/v1/sender_identities",
                                "limit=100&hidden=true",
                                collection("sender_identities", null, sender))),
                project("9", null, null, sender));

        s = unpaged("catalog-campaigns-actions", "campaigns_actions");
        String action = dated(VALUE, "updated", FIRST);
        assertSearch(
                s,
                List.of(
                        parent("campaigns", "2"),
                        get("/v1/campaigns/2/actions", null, collection("actions", null, action))),
                project("9", "2", FIRST, action));

        s = unpaged("catalog-broadcast-actions", "broadcast_actions");
        assertSearch(
                s,
                List.of(
                        parent("broadcasts", "4"),
                        get("/v1/broadcasts/4/actions", null, collection("actions", null, action))),
                project("9", "4", FIRST, action));

        s = unpaged("catalog-newsletter-variants", "newsletter_variants");
        assertSearch(
                s,
                List.of(
                        get(
                                "/v1/newsletters",
                                "limit=100",
                                collection("newsletters", null, "{\"id\":3}")),
                        get(
                                "/v1/newsletters/3/contents",
                                null,
                                collection("contents", null, VALUE))),
                project("9", "3", null, VALUE));

        s = unpaged("catalog-segment-usage", "segment_usage");
        String usage =
                "{\"segment_id\":6,\"campaigns\":[1,2],\"draft_newsletters\":[],\"sent_newsletters\":[3]}";
        assertSearch(
                s,
                List.of(
                        parent("segments", "6"),
                        get("/v1/segments/6/used_by", null, "{\"used_by\":" + usage + "}")),
                project("6", "6", null, usage));

        s = new Settings("catalog-membership", "segment_memberships");
        String member = "{\"cio_id\":\"a3000010\",\"id\":\"customer\",\"email\":null}";
        assertSearch(
                s,
                List.of(
                        parent("segments", "6"),
                        get(
                                "/v1/segments/6/membership",
                                "limit=100",
                                collection("identifiers", null, member))),
                project("a3000010", "6", null, member));

        s = new Settings("catalog-messages", "messages");
        String message =
                "{\"id\":\"delivery=+_\",\"created\":"
                        + FIRST
                        + ",\"metrics\":{\"sent\":"
                        + FIRST
                        + "}}";
        assertSearch(
                s,
                List.of(messagePage(100, FIRST, END, null, null, message)),
                project("delivery=+_", null, FIRST, message));

        s = new Settings("catalog-activities", "activities");
        String activity =
                "{\"id\":\"activity-1\",\"timestamp\":" + FIRST + ",\"data\":{\"name\":\"new\"}}";
        assertSearch(
                s,
                List.of(
                        get(
                                "/v1/activities",
                                "limit=100&deleted=true",
                                collection("activities", null, activity))),
                project("activity-1", null, FIRST, activity));

        s = new Settings("catalog-people", "people");
        String person = person("u1", "person@example.invalid");
        assertSearch(
                s,
                List.of(search(100, null, null, "u1"), attributes(List.of("u1"), person)),
                project("u1", null, null, person));

        s = new Settings("catalog-suppressions", "esp_suppressions");
        String address =
                "{\"email\":\"bounce@example.invalid\",\"created\":1704067200,\"status\":\"550\"}";
        assertSearch(
                s,
                List.of(
                        esp("bounces", null, 0, 100, collection("suppressions", null, address)),
                        esp("blocks", null, 0, 100, "{\"suppressions\":null}"),
                        esp("spam_reports", null, 0, 100, "{\"suppressions\":[]}"),
                        esp("invalid_emails", null, 0, 100, "{\"suppressions\":null}")),
                project("bounce@example.invalid", "bounces", null, address));
    }

    @Test
    void usesTheSelectedRegionalAppHostWithNoChangesToTheToken() throws Exception {
        Settings s = unpaged("app-eu", "workspaces");
        s.region = "EU";
        assertSearch(
                s,
                List.of(
                        get("/v1/workspaces", null, collection("workspaces", null, VALUE))
                                .put("host", CustomerIOPeer.APP_EU)),
                project("9", null, null, VALUE));
    }

    @Test
    void doesNotDropOldParentsAndEncodesOpaqueContinuationExactly() throws Exception {
        Settings s = unpaged("old-parent-cursor", "campaigns_actions");
        String recent = dated(VALUE, "updated", FIRST);
        String later = dated("{\"id\":10}", "updated", END);
        assertSearch(
                s,
                List.of(
                        get(
                                "/v1/campaigns",
                                null,
                                collection(
                                        "campaigns",
                                        null,
                                        "{\"id\":1,\"updated\":1}",
                                        "{\"id\":2,\"updated\":2}")),
                        get(
                                "/v1/campaigns/1/actions",
                                null,
                                collection("actions", TAIL, "{\"id\":77,\"updated\":1}")),
                        get(
                                "/v1/campaigns/1/actions",
                                "start=" + ENCODED_TAIL,
                                collection("actions", null, recent)),
                        get("/v1/campaigns/2/actions", null, collection("actions", null, later))),
                project("9", "1", FIRST, recent),
                project("10", "2", END, later));
    }

    @Test
    void reloadsNewsletterParentsAcrossEmptyButContinuingInventoryPages() throws Exception {
        Settings s = unpaged("newsletter-parents", "newsletter_variants");
        assertSearch(
                s,
                List.of(
                        get("/v1/newsletters", "limit=100", collection("newsletters", "next")),
                        get(
                                "/v1/newsletters",
                                "limit=100&start=next",
                                collection("newsletters", null, "{\"id\":100}")),
                        get(
                                "/v1/newsletters/100/contents",
                                null,
                                collection("contents", null, VALUE))),
                project("9", "100", null, VALUE));
    }

    @Test
    void preservesNativeBroadcastPaginationWhenTheOptionalTokenIsReturned() throws Exception {
        Settings s = unpaged("broadcast-legacy-next", "broadcast_actions");
        String row = dated(VALUE, "updated", FIRST);
        assertSearch(
                s,
                List.of(
                        parent("broadcasts", "4"),
                        get("/v1/broadcasts/4/actions", null, collection("actions", "next")),
                        get(
                                "/v1/broadcasts/4/actions",
                                "start=next",
                                collection("actions", null, row))),
                project("9", "4", FIRST, row));
    }

    @Test
    void boundsPeopleGroupsAtOneHundredAndAllowsOnlyRequestedIdentifiers() throws Exception {
        Settings s = new Settings("people-101", "people");
        s.size = 101;
        List<String> ids = new ArrayList<>();
        for (int index = 0; index <= 100; index++) {
            ids.add("u" + index);
        }
        String one = person("u0", "a@example.invalid");
        String two = person("u100", "b@example.invalid");
        String three = "{\"attributes\":{\"cio_id\":\"u101\",\"x\":\"legacy\"},\"devices\":[]}";
        assertSearch(
                s,
                List.of(
                        search(101, null, TAIL, ids.toArray(new String[0])),
                        attributes(ids.subList(0, 100), one),
                        attributes(ids.subList(100, 101), two),
                        search(101, ENCODED_TAIL, null, "u101"),
                        attributes(List.of("u101"), three)),
                project("u0", null, null, one),
                project("u100", null, null, two),
                project("u101", null, null, three));

        fails(
                new Settings("people-unexpected", "people"),
                List.of(search(100, null, null, "u0"), attributes(List.of("u0"), one, two)),
                "unexpected or duplicate person");
        fails(
                new Settings("people-duplicate", "people"),
                List.of(search(100, null, null, "u0", "u0")),
                "duplicate person identifier");
    }

    @Test
    void keepsEqualMembershipIdentifiersUnderDifferentParentSegments() throws Exception {
        Settings s = new Settings("membership-parent-key", "segment_memberships");
        s.size = 1;
        String row = "{\"cio_id\":\"u1\",\"id\":null,\"email\":\"member@example.invalid\"}";
        assertSearch(
                s,
                List.of(
                        get(
                                "/v1/segments",
                                null,
                                collection("segments", null, "{\"id\":1}", "{\"id\":2}")),
                        get(
                                "/v1/segments/1/membership",
                                "limit=1",
                                collection("identifiers", "next", row)),
                        get(
                                "/v1/segments/1/membership",
                                "limit=1&start=next",
                                collection("identifiers", null)),
                        get(
                                "/v1/segments/2/membership",
                                "limit=1",
                                collection("identifiers", null, row))),
                project("u1", "1", null, row),
                project("u1", "2", null, row));
        fails(
                unpaged("used-by-wrong-scope", "segment_usage"),
                List.of(
                        parent("segments", "1"),
                        get("/v1/segments/1/used_by", null, "{\"used_by\":{\"segment_id\":2}}")),
                "different segment");
    }

    @Test
    void paginatesEachSuppressionTypeAndDomainUsingRawOffsets() throws Exception {
        Settings s = new Settings("esp-by-domain", "esp_suppressions");
        s.config = "/customerio-domain.conf";
        s.size = 1;
        String first = "{\"email\":\"bounce@example.invalid\",\"reason\":\"one\"}";
        String next = "{\"email\":\"another@example.invalid\",\"reason\":\"two\"}";
        assertSearch(
                s,
                List.of(
                        esp(
                                "bounces",
                                "mail.one.invalid",
                                0,
                                1,
                                collection("suppressions", null, first)),
                        esp(
                                "bounces",
                                "mail.one.invalid",
                                1,
                                1,
                                collection("suppressions", null, next)),
                        esp("bounces", "mail.one.invalid", 2, 1, "{\"suppressions\":null}"),
                        esp(
                                "bounces",
                                "mail.two.invalid",
                                0,
                                1,
                                collection("suppressions", null, first)),
                        esp("bounces", "mail.two.invalid", 1, 1, "{\"suppressions\":null}"),
                        esp("blocks", "mail.one.invalid", 0, 1, "{\"suppressions\":null}"),
                        esp("blocks", "mail.two.invalid", 0, 1, "{\"suppressions\":null}"),
                        esp("spam_reports", "mail.one.invalid", 0, 1, "{\"suppressions\":null}"),
                        esp("spam_reports", "mail.two.invalid", 0, 1, "{\"suppressions\":null}"),
                        esp("invalid_emails", "mail.one.invalid", 0, 1, "{\"suppressions\":null}"),
                        esp("invalid_emails", "mail.two.invalid", 0, 1, "{\"suppressions\":null}")),
                project("bounce@example.invalid", "bounces@mail.one.invalid", null, first),
                project("another@example.invalid", "bounces@mail.one.invalid", null, next),
                project("bounce@example.invalid", "bounces@mail.two.invalid", null, first));
    }

    @Test
    void cutsDisjointInclusiveMessageWindowsAndAcceptsOpaquePageTokens() throws Exception {
        Settings s = new Settings("message-windows", "messages");
        s.end = "2024-01-31T00:00:00Z";
        long join = FIRST + 30 * DAY;
        String last = dated("{\"id\":\"last\"}", "created", join - 1);
        String first = dated("{\"id\":\"first\"}", "created", join);
        assertSearch(
                s,
                List.of(
                        messagePage(100, FIRST, join - 1, null, TAIL, last),
                        messagePage(100, FIRST, join - 1, ENCODED_TAIL, null),
                        messagePage(100, join, join, null, null, first)),
                project("last", null, join - 1, last),
                project("first", null, join, first));
    }

    @Test
    void appliesRequestedWatermarkLookbacksToMessagesActivitiesAndMetadata() throws Exception {
        Settings messages = new Settings("message-lookback", "messages");
        messages.start = "2024-01-01T00:00:00Z";
        messages.end = "2024-02-15T00:00:00Z";
        messages.watermark = FIRST + 40 * DAY;
        long start = FIRST + 10 * DAY, join = start + 30 * DAY, end = FIRST + 45 * DAY;
        assertSearch(
                messages,
                List.of(
                        messagePage(100, start, join - 1, null, null),
                        messagePage(100, join, end, null, null)));

        Settings activities = new Settings("activities-lookback", "activities");
        activities.end = "2024-01-16T00:00:00Z";
        activities.watermark = FIRST + 14 * DAY;
        long lower = FIRST + 7 * DAY;
        String outside = dated("{\"id\":\"old\"}", "timestamp", lower - 1);
        String bound = dated("{\"id\":\"at-bound\"}", "timestamp", lower);
        String future = dated("{\"id\":\"future\"}", "timestamp", FIRST + 16 * DAY);
        assertSearch(
                activities,
                List.of(
                        get(
                                "/v1/activities",
                                "limit=100&deleted=true",
                                collection("activities", TAIL, outside, future)),
                        get(
                                "/v1/activities",
                                "limit=100&start=" + ENCODED_TAIL + "&deleted=true",
                                collection("activities", null, bound, bound))),
                project("at-bound", null, lower, bound),
                project("at-bound", null, lower, bound));

        Settings metadata = unpaged("metadata-lookback", "campaigns");
        metadata.watermark = FIRST + 7200;
        String exactly = dated(VALUE, "updated", FIRST + 3600);
        assertSearch(
                metadata,
                List.of(
                        get(
                                "/v1/campaigns",
                                null,
                                collection(
                                        "campaigns",
                                        null,
                                        dated("{\"id\":2}", "updated", FIRST + 3599),
                                        exactly))),
                project("9", null, FIRST + 3600, exactly));
    }

    @Test
    void rejectsRepeatedOrMalformedContinuationAndFiniteEmptyPageBudget() throws Exception {
        Settings repeated = new Settings("repeated", "newsletters");
        fails(
                repeated,
                List.of(
                        get("/v1/newsletters", "limit=100", collection("newsletters", "c1")),
                        get(
                                "/v1/newsletters",
                                "limit=100&start=c1",
                                collection("newsletters", "c2")),
                        get(
                                "/v1/newsletters",
                                "limit=100&start=c2",
                                collection("newsletters", "c1"))),
                "repeated App API continuation");
        fails(
                new Settings("malformed-next", "newsletters"),
                List.of(get("/v1/newsletters", "limit=100", "{\"newsletters\":[],\"next\":42}")),
                "invalid continuation token");
        Settings limited = new Settings("page-budget", "newsletters");
        limited.pages = 1;
        fails(
                limited,
                List.of(get("/v1/newsletters", "limit=100", collection("newsletters", TAIL))),
                "max_pages exhausted");
    }

    @Test
    void rejectsRepeatedSuppressionOffsetBeforePublishingItsDuplicate() throws Exception {
        Settings s = new Settings("esp-repeated", "esp_suppressions");
        s.size = 1;
        String record = "{\"email\":\"suppressed@example.invalid\"}";
        program(
                s.name,
                List.of(
                        esp("bounces", null, 0, 1, collection("suppressions", null, record)),
                        esp("bounces", null, 1, 1, collection("suppressions", null, record))));
        assertSafeFailure(run(s), "ESP offset returned the previous page again");
        consumed(s.name, 2);
    }

    @Test
    void validatesResponseShapeByteLimitsAndCredentialsBeforePublication() throws Exception {
        fails(
                unpaged("bad-parent-id", "campaigns_actions"),
                List.of(
                        get(
                                "/v1/campaigns",
                                null,
                                collection("campaigns", null, "{\"id\":\"..\"}"))),
                "invalid numeric Customer.io parent identifier");
        for (String body :
                List.of(
                        "{\"workspaces\":{\"id\":1}}",
                        "{\"workspaces\":[1]}",
                        "{\"workspaces\":[{\"id\":1},{\"id\":false}]}",
                        "{\"workspaces\":[],\"workspaces\":[]}")) {
            Settings s = unpaged("bad-json-" + body.hashCode(), "workspaces");
            String reason =
                    body.contains("false")
                            ? "invalid entity identifier"
                            : body.contains("[],") ? "invalid JSON response" : "workspaces";
            fails(s, List.of(get("/v1/workspaces", null, body)), reason);
        }
        Settings limited = unpaged("expanded-body-limit", "workspaces");
        limited.bytes = 1024;
        fails(
                limited,
                List.of(
                        get(
                                        "/v1/workspaces",
                                        null,
                                        collection(
                                                "workspaces",
                                                null,
                                                "{\"id\":1,\"value\":\""
                                                        + "x".repeat(1600)
                                                        + "\"}"))
                                .put("mode", "gzip")),
                "response exceeds max_response_bytes");
        Settings blank = unpaged("invalid-token", "workspaces");
        blank.token = "invalid token";
        fails(blank, List.of(), "token must be a nonempty printable ASCII credential");
        Settings unpagedWithSize = new Settings("invalid-size", "workspaces");
        fails(unpagedWithSize, List.of(), "page_size is unsupported");
    }

    @Test
    void acceptsGzipAndRejectsMalformedUtf8BeforeAnyOutput() throws Exception {
        Settings compressed = unpaged("app-gzip", "workspaces");
        assertSearch(
                compressed,
                List.of(
                        get("/v1/workspaces", null, collection("workspaces", null, VALUE))
                                .put("mode", "gzip")),
                project("9", null, null, VALUE));

        Settings malformed = unpaged("app-malformed-utf8", "workspaces");
        String badUtf8 =
                Base64.getEncoder().encodeToString(new byte[] {'{', (byte) 0xc3, '{', '}'});
        fails(
                malformed,
                List.of(get("/v1/workspaces", null, "").put("bytes", badUtf8)),
                "response is not valid UTF-8");
    }

    @Test
    void repeatsReadOnlySearchAfterThrottlingButDoesNotRetryAnAuthFailure() throws Exception {
        Settings s = new Settings("people-throttled", "people");
        s.attempts = 2;
        ObjectNode query = search(100, null, null, "u9");
        assertSearch(
                s,
                List.of(
                        query.deepCopy().put("status", 429).put("Retry-After", "1"),
                        query,
                        attributes(List.of("u9"))));
        delayAtLeast(s.name, 900);
        Settings restricted = unpaged("app-denied", "workspaces");
        restricted.attempts = 4;
        fails(
                restricted,
                List.of(get("/v1/workspaces", null, "private-provider-message").put("status", 403)),
                "HTTP 403");
    }

    @Test
    void enforcesTrustHostnameAndNoRedirectAcrossAppAndTrackAuthorities() throws Exception {
        Settings s = unpaged("untrusted-app", "workspaces");
        s.trust = wrongTrust;
        fails(s, List.of(), "HTTPS or TLS exchange failed");

        selectIdentity("wrong-name");
        Settings name = unpaged("wrong-name-app", "workspaces");
        name.trust = wrongNameTrust;
        fails(name, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("trusted");

        fails(
                unpaged("app-redirect", "workspaces"),
                List.of(get("/v1/workspaces", null, "").put("mode", "redirect").put("status", 307)),
                "HTTP 307");
    }

    @Test
    void stopsABlockedSourceWithAnAbsoluteDeadlineThenCancellation() throws Exception {
        Settings s = unpaged("app-deadline", "workspaces");
        s.operation = 2500;
        ObjectNode partial =
                get("/v1/workspaces", null, collection("workspaces", null, VALUE))
                        .put("mode", "trickle");
        try {
            fails(s, List.of(partial), "request deadline exceeded");
        } finally {
            engine.touch(s.name + ".release");
        }

        Settings cancel = unpaged("app-cancel", "workspaces");
        program(cancel.name, List.of(partial.deepCopy().put("mode", "partial")));
        String id = jobId();
        Future<Container.ExecResult> job =
                tasks.submit(() -> engine.executeJob(cancel.file(), id, cancel.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancel.name + ".started"));
            success(engine.cancelJob(id));
            job.get(30, TimeUnit.SECONDS);
            assertRows(cancel.name, List.of());
            consumed(cancel.name, 1);
        } finally {
            engine.touch(cancel.name + ".release");
            if (!job.isDone()) {
                job.cancel(true);
            }
        }
    }

    @Test
    void restoresAnActualParentSavepointWithoutRewritingTheCompletedChild() throws Exception {
        Settings s = unpaged("parent-savepoint", "campaigns_actions");
        ObjectNode parents =
                get(
                        "/v1/campaigns",
                        null,
                        collection("campaigns", null, "{\"id\":1}", "{\"id\":2}"));
        String first = dated("{\"id\":10}", "updated", FIRST);
        String second = dated("{\"id\":20}", "updated", END);
        ObjectNode one = get("/v1/campaigns/1/actions", null, collection("actions", null, first));
        ObjectNode two = get("/v1/campaigns/2/actions", null, collection("actions", null, second));
        String id = saveBlocked(s, List.of(parents, one, two.deepCopy().put("mode", "partial")));
        assertRows(s.name, List.of(project("10", "1", FIRST, first)));
        program("parent-resumed", List.of(parents, two));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("parent-resumed", 2);
        assertRows(
                s.name, List.of(project("10", "1", FIRST, first), project("20", "2", END, second)));
    }

    @Test
    void restoresAnActualMessagesWindowSavepointAtTheFrozenNextRange() throws Exception {
        Settings s = new Settings("window-savepoint", "messages");
        s.end = "2024-01-31T00:00:00Z";
        long join = FIRST + 30 * DAY;
        String left = dated("{\"id\":\"left\"}", "created", join - 1);
        String right = dated("{\"id\":\"right\"}", "created", join);
        ObjectNode one = messagePage(100, FIRST, join - 1, null, null, left);
        ObjectNode two = messagePage(100, join, join, null, null, right);
        String id = saveBlocked(s, List.of(one, two.deepCopy().put("mode", "partial")));
        assertRows(s.name, List.of(project("left", null, join - 1, left)));
        program("message-window-resumed", List.of(two));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("message-window-resumed", 1);
        assertRows(
                s.name,
                List.of(
                        project("left", null, join - 1, left),
                        project("right", null, join, right)));
    }

    @Test
    void restoresACompletedSourceWithoutNetworkOrRepeatedRows() throws Exception {
        Settings s = unpaged("terminal", "workspaces");
        s.config = "/customerio-terminal.conf";
        List<JsonNode> wanted = List.of(project("9", null, null, VALUE));
        program(
                s.name,
                List.of(get("/v1/workspaces", null, collection("workspaces", null, VALUE))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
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
        Future<Container.ExecResult> restored =
                tasks.submit(() -> engine.restoreJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
            assertRows(s.name, wanted);
            consumed("terminal-restored", 0);
        } finally {
            if (!restored.isDone()) {
                engine.cancelJob(id);
            }
            restored.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesPackagedReaderPrefixSuffixAndParentChangesAtThePublicationBoundary()
            throws Exception {
        String[] rows = new String[33];
        for (int index = 0; index < rows.length; index++) {
            rows[index] =
                    dated("{\"id\":" + index + ",\"value\":\"stable\"}", "updated", FIRST + index);
        }
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "changed-order",
                        "changed-parent")) {
            ObjectNode membership =
                    get(
                            "/v1/segments/4/membership",
                            "limit=100",
                            collection("identifiers", null, memberships(rows)));
            ObjectNode inventory = parent("segments", "4");
            String[] replay = rows.clone();
            List<ObjectNode> requests = new ArrayList<>(List.of(inventory, membership));
            if (mode.equals("changed-parent")) {
                requests.add(
                        get(
                                "/v1/segments",
                                null,
                                collection("segments", null, "{\"id\":4,\"change\":true}")));
            } else {
                if (mode.equals("changed-order")) {
                    String first = replay[0];
                    replay[0] = replay[1];
                    replay[1] = first;
                } else if (mode.startsWith("changed-")) {
                    int index = mode.equals("changed-prefix") ? 0 : 32;
                    replay[index] = replay[index].replace("stable", "changed");
                }
                requests.add(inventory);
                requests.add(
                        get(
                                "/v1/segments/4/membership",
                                "limit=100",
                                collection("identifiers", null, memberships(replay))));
            }
            String name = "probe-" + mode;
            program(name, requests);
            success(engine.probe(mode));
            consumed(name, requests.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String[] memberships(String[] rows) throws IOException {
        String[] records = new String[rows.length];
        for (int index = 0; index < rows.length; index++) {
            ObjectNode record = (ObjectNode) JSON.readTree(rows[index]);
            record.put("cio_id", "u" + record.path("id").asInt());
            records[index] = record.toString();
        }
        return records;
    }

    private static String person(String id, String email) {
        return "{\"customer\":{\"identifiers\":{\"cio_id\":\""
                + id
                + "\",\"email\":\""
                + email
                + "\",\"id\":null},\"devices\":[],\"attributes\":{\"cio_id\":\""
                + id
                + "\"}}}";
    }

    private static ObjectNode project(String id, String parent, Long timestamp, String raw)
            throws IOException {
        ObjectNode row = JSON.createObjectNode();
        row.put("entity_id", id).put("parent_id", parent);
        row.set("timestamp", JSON.readTree(timestamp == null ? "null" : Long.toString(timestamp)));
        row.set("data", JSON.readTree(raw));
        return row;
    }

    private static Settings unpaged(String name, String resource) {
        Settings s = new Settings(name, resource);
        s.config = "/customerio-unpaged.conf";
        return s;
    }

    private static String dated(String row, String key, long time) {
        return row.substring(0, row.length() - 1) + ",\"" + key + "\":" + time + "}";
    }

    private static String collection(String name, String next, String... rows) {
        String token = next == null ? "" : ",\"next\":" + JSON.getNodeFactory().textNode(next);
        return "{\"" + name + "\":[" + String.join(",", rows) + "]" + token + "}";
    }

    private static ObjectNode get(String path, String query, String json) {
        ObjectNode step =
                JSON.createObjectNode()
                        .put("method", "GET")
                        .put("path", path)
                        .put("response", json);
        if (query != null) {
            step.put("query", query);
        }
        return step;
    }

    private static ObjectNode parent(String collection, String id) {
        return get("/v1/" + collection, null, collection(collection, null, "{\"id\":" + id + "}"));
    }

    private static ObjectNode search(int limit, String token, String next, String... users)
            throws IOException {
        String[] ids = new String[users.length];
        for (int index = 0; index < users.length; index++) {
            ids[index] = "{\"cio_id\":\"" + users[index] + "\",\"id\":null,\"email\":null}";
        }
        ObjectNode result =
                get(
                        "/v1/customers",
                        "limit=" + limit + (token == null ? "" : "&start=" + token),
                        collection("identifiers", next, ids));
        result.put("method", "POST");
        result.set(
                "body",
                JSON.readTree(
                        "{\"filter\":{\"and\":[{\"attribute\":{\"field\":\"cio_id\",\"operator\":\"exists\"}}]}}"));
        return result;
    }

    private static ObjectNode attributes(List<String> ids, String... people) {
        ObjectNode result =
                get(
                        "/v1/customers/attributes",
                        "id_type=cio_id",
                        collection("customers", null, people));
        result.put("method", "POST");
        ArrayNode values = result.putObject("body").putArray("ids");
        ids.forEach(id -> values.add("cio_" + id));
        return result;
    }

    private static ObjectNode esp(String type, String domain, int offset, int limit, String json) {
        return get(
                "/v1/esp/suppression/" + type,
                (domain == null ? "" : "domain=" + domain + "&")
                        + "offset="
                        + offset
                        + "&limit="
                        + limit,
                json);
    }

    private static ObjectNode messagePage(
            int limit, long start, long end, String token, String next, String... rows) {
        return get(
                "/v1/messages",
                "limit="
                        + limit
                        + (token == null ? "" : "&start=" + token)
                        + "&start_ts="
                        + start
                        + "&end_ts="
                        + end,
                collection("messages", next, rows));
    }

    @Test
    void identifiesPeopleWithExactTypedAttributesAndDoesNotSendEmptyBatches() throws Exception {
        String name = "identify-native";
        ObjectNode first = input("upsert@example.invalid", "set", 7L);
        ObjectNode second = input("another@example.invalid", null, 8L);
        ObjectNode third = input("third@example.invalid", "last", 9L);
        List<JsonNode> rows = List.of(first, second, third);
        JsonNode one = personEntry(first, false),
                two = personEntry(second, false),
                three = personEntry(third, false);
        List<ObjectNode> steps =
                List.of(
                        track("US", 200, "", List.of(0, 1), one, two),
                        track("US", 200, "", List.of(0), three));
        writeJob(new Target(name, false, 2), rows, steps);
        assertAccepted(name, one, two, three);

        String empty = "identify-empty";
        writeJob(new Target(empty, false, 2), List.of(), List.of());
        assertAccepted(empty);
    }

    @Test
    void sendsTrackEventsToTheEuWithOptionalEventIdAndNumericSeconds() throws Exception {
        String name = "event-native-eu";
        ObjectNode first = input("event@example.invalid", "保留+雪", 1234567890123456789L);
        first.put("event_name", "purchase");
        first.put("event_id", KEY);
        first.put("timestamp", FIRST);
        ObjectNode second = input("event@example.invalid", null, 0L);
        second.put("event_name", "purchase");
        Target target = new Target(name, true, 100);
        target.region = "EU";
        JsonNode left = personEntry(first, true), right = personEntry(second, true);
        writeJob(
                target,
                List.of(first, second),
                List.of(track("EU", 200, "{}", List.of(0, 1), left, right)));
        assertAccepted(name, left, right);
    }

    @Test
    void splitsAtTheUtf8BatchBoundaryBeforeAppendingTheNextRow() throws Exception {
        String name = "event-byte-flush";
        List<JsonNode> rows = new ArrayList<>();
        List<JsonNode> expected = new ArrayList<>();
        for (int index = 0; index < 17; index++) {
            ObjectNode row = input("event@example.invalid", "雪".repeat(10500), index);
            row.put("event_name", "batch");
            rows.add(row);
            expected.add(personEntry(row, true));
        }
        List<Integer> accepted = new ArrayList<>();
        for (int index = 0; index < 15; index++) {
            accepted.add(index);
        }
        writeJob(
                new Target(name, true, 100),
                rows,
                List.of(
                        track(
                                "US",
                                200,
                                "",
                                accepted,
                                expected.subList(0, 15).toArray(new JsonNode[0])),
                        track(
                                "US",
                                200,
                                "",
                                List.of(0, 1),
                                expected.subList(15, 17).toArray(new JsonNode[0]))));
        assertAccepted(name, expected.toArray(new JsonNode[0]));
    }

    @Test
    void rejectsInvalidInputWithoutSendingOversizedOrAmbiguousEntities() throws Exception {
        ObjectNode tooLarge = input("sized@example.invalid", "雪".repeat(11000), 5L);
        ObjectNode missingEmail = input(null, "value", 5L);
        ObjectNode invalidName = input("test@example.invalid", "value", 5L);
        invalidName.put("event_name", "雪".repeat(34));
        ObjectNode invalidUlid = input("test@example.invalid", "value", 5L);
        invalidUlid.put("event_name", "valid").put("event_id", KEY.toLowerCase(Locale.ROOT));
        ObjectNode negativeTimestamp = input("test@example.invalid", "value", 5L);
        negativeTimestamp.put("event_name", "valid").put("timestamp", -1L);
        for (Map.Entry<ObjectNode, String> entry :
                Map.of(
                                tooLarge,
                                "32000 UTF-8 byte limit",
                                missingEmail,
                                "person_email must be",
                                invalidName,
                                "event_name must be",
                                invalidUlid,
                                "event_id must be an uppercase ULID",
                                negativeTimestamp,
                                "invalid epoch-second cursor")
                        .entrySet()) {
            Target target =
                    new Target(
                            "invalid-write-" + entry.getValue().hashCode(),
                            entry.getKey().hasNonNull("event_name"),
                            100);
            assertWriteFailure(target, List.of(entry.getKey()), List.of(), entry.getValue());
        }
    }

    @Test
    void routesOnlyTheRejectedRowAndNeverResendsTheAcceptedSubsetOn207() throws Exception {
        Target target = new Target("partial-routed", true, 100);
        target.config = "/customerio-route.conf";
        ObjectNode left = input("left@example.invalid", "left", 1L);
        ObjectNode missed = input("rejected@example.invalid", "rejected", 2L);
        ObjectNode right = input("right@example.invalid", "right", 3L);
        for (ObjectNode record : List.of(left, missed, right)) {
            record.put("event_name", "observe");
        }
        String response =
                "{\"errors\":[{\"batch_index\":1,\"reason\":\"invalid\","
                        + "\"field\":\"attributes\",\"message\":\"private-provider-message\"},"
                        + "{\"batch_index\":1,\"reason\":\"invalid\",\"field\":\"name\"}]}";
        JsonNode one = personEntry(left, true),
                two = personEntry(missed, true),
                three = personEntry(right, true);
        writeJob(
                target,
                List.of(left, missed, right),
                List.of(track("US", 207, response, List.of(0, 2), one, two, three)));
        assertAccepted(target.name, one, three);
        List<String> failures = engine.rows(target.name + "-errors");
        assertEquals(1, failures.size(), failures.toString());
        JsonNode row = JSON.readTree(failures.get(0));
        assertEquals("SINK", row.path("error_stage").asText());
        assertEquals("CustomerIO", row.path("plugin_name").asText());
        assertTrue(row.path("error_message").asText().contains("batch index 1"), row.toString());
        assertTrue(
                row.path("original_data").asText().contains("rejected@example.invalid"),
                row.toString());
        assertFalse(row.toString().contains("private-provider-message"), row.toString());
    }

    @Test
    void failsAPartialBatchWithoutRoutingAndRejectsInvalid207BeforeReporting() throws Exception {
        ObjectNode first = input("a@example.invalid", "one", 1L);
        ObjectNode next = input("b@example.invalid", "two", 2L);
        JsonNode one = personEntry(first, false), two = personEntry(next, false);
        Target plain = new Target("partial-default", false, 2);
        assertWriteFailure(
                plain,
                List.of(first, next),
                List.of(
                        track(
                                "US",
                                207,
                                "{\"errors\":[{\"batch_index\":0}]}",
                                List.of(1),
                                one,
                                two)),
                "remaining rows already accepted");
        assertAccepted(plain.name, two);

        for (String body :
                List.of(
                        "{\"errors\":[{\"batch_index\":0},{\"batch_index\":2}]}",
                        "{\"errors\":[{\"batch_index\":\"0\"}]}",
                        "{\"errors\":[]}",
                        "{\"error\":null}")) {
            Target routed = new Target("partial-invalid-" + body.hashCode(), false, 10);
            routed.config = "/customerio-route.conf";
            assertWriteFailure(
                    routed,
                    List.of(first, next),
                    List.of(track("US", 207, body, List.of(1), one, two)),
                    "batch outcome is unknown");
            assertAccepted(routed.name, two);
            assertEquals(List.of(), engine.rows(routed.name + "-errors"));
        }
    }

    @Test
    void doesNotRetryAmbiguousWritesStatusesOrRegionalRedirects() throws Exception {
        ObjectNode first = input("once@example.invalid", "one", 1L);
        JsonNode expected = personEntry(first, false);
        Target ambiguous = new Target("track-unavailable", false, 1);
        assertWriteFailure(
                ambiguous,
                List.of(first),
                List.of(track("US", 200, "", List.of(0), expected).put("mode", "disconnect")),
                "batch outcome is unknown");
        assertAccepted(ambiguous.name, expected);
        for (int status : List.of(400, 401, 429, 503, 307, 204)) {
            Target target = new Target("track-http-" + status, false, 1);
            ObjectNode reply = track("US", status, "private-provider-message", List.of(), expected);
            if (status == 307) {
                reply.put("mode", "redirect");
            } else if (status == 429) {
                reply.put("Retry-After", "1");
            } else if (status == 204) {
                reply.put("response", "");
            }
            assertWriteFailure(target, List.of(first), List.of(reply), "unexpected HTTP " + status);
            assertAccepted(target.name);
        }
    }

    @Test
    void boundsTrackReadsAndDoesNotCreateANewSideEffectAfterCancel() throws Exception {
        Target target = new Target("track-deadline", false, 1);
        target.deadline = 2500;
        ObjectNode first = input("timeout@example.invalid", "unknown", 1L);
        JsonNode expected = personEntry(first, false);
        ObjectNode pending =
                track("US", 207, "{\"errors\":[{\"batch_index\":0}]}", List.of(0), expected)
                        .put("mode", "partial");
        try {
            assertWriteFailure(
                    target, List.of(first), List.of(pending), "request deadline exceeded");
        } finally {
            engine.touch(target.name + ".release");
        }
        assertAccepted(target.name, expected);

        Target cancel = new Target("track-cancel", false, 1);
        stageInput(cancel.name, List.of(first));
        program(cancel.name, List.of(pending));
        String id = jobId();
        Future<Container.ExecResult> job =
                tasks.submit(() -> engine.executeJob(cancel.config, id, cancel.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancel.name + ".started"));
            success(engine.cancelJob(id));
            job.get(30, TimeUnit.SECONDS);
            consumed(cancel.name, 1);
            assertAccepted(cancel.name, expected);
        } finally {
            engine.touch(cancel.name + ".release");
            if (!job.isDone()) {
                job.cancel(true);
            }
        }
    }

    private void writeJob(Target target, List<JsonNode> records, List<ObjectNode> steps)
            throws Exception {
        stageInput(target.name, records);
        program(target.name, steps);
        success(engine.executeJob(target.config, jobId(), target.variables()));
        consumed(target.name, steps.size());
    }

    private void assertWriteFailure(
            Target target, List<JsonNode> records, List<ObjectNode> steps, String reason)
            throws Exception {
        stageInput(target.name, records);
        program(target.name, steps);
        assertSafeFailure(engine.executeJob(target.config, jobId(), target.variables()), reason);
        consumed(target.name, steps.size());
    }

    private void stageInput(String name, List<JsonNode> rows) throws IOException {
        Path source = Files.createTempFile(directory, "input-", ".ndjson");
        List<String> content = new ArrayList<>();
        rows.forEach(value -> content.add(value.toString()));
        Files.write(source, content);
        engine.install(source, name + ".ndjson");
    }

    private void assertAccepted(String name, JsonNode... expected) throws Exception {
        List<JsonNode> actual = new ArrayList<>();
        for (String line : engine.lines(name + ".accepted")) {
            actual.add(JSON.readTree(line));
        }
        List<JsonNode> canonical = new ArrayList<>();
        for (JsonNode row : expected) {
            canonical.add(JSON.readTree(row.toString()));
        }
        assertEquals(canonical, actual, name);
    }

    private static ObjectNode input(String email, String note, long count) throws IOException {
        ObjectNode input =
                JSON.createObjectNode()
                        .put("person_email", email)
                        .putNull("event_name")
                        .putNull("event_id")
                        .putNull("timestamp")
                        .put("count", count)
                        .put("note", note);
        input.set("metric", JSON.readTree("123456789012345678.123456789012345"));
        input.putArray("tags").add("naïve").add("雪").addNull();
        input.putObject("detail").put("lang", "旅").putNull("missing");
        return input;
    }

    private static JsonNode personEntry(ObjectNode input, boolean event) {
        ObjectNode entry =
                JSON.createObjectNode()
                        .put("type", "person")
                        .put("action", event ? "event" : "identify");
        entry.putObject("identifiers").set("email", input.get("person_email"));
        ObjectNode attributes = input.deepCopy();
        attributes.remove("person_email");
        if (event) {
            entry.set("name", attributes.remove("event_name"));
            if (attributes.hasNonNull("event_id")) {
                entry.set("id", attributes.get("event_id"));
            }
            if (attributes.hasNonNull("timestamp")) {
                entry.set("timestamp", attributes.get("timestamp"));
            }
            attributes.remove(List.of("event_id", "timestamp"));
        }
        entry.set("attributes", attributes);
        return entry;
    }

    private static ObjectNode track(
            String region, int status, String response, List<Integer> accepted, JsonNode... rows) {
        ObjectNode step =
                get("/api/v2/batch", null, response)
                        .put("method", "POST")
                        .put(
                                "host",
                                region.equals("US")
                                        ? CustomerIOPeer.TRACK_US
                                        : CustomerIOPeer.TRACK_EU)
                        .put("status", status);
        ArrayNode batch = step.putObject("body").putArray("batch");
        for (JsonNode row : rows) {
            batch.add(row);
        }
        ArrayNode persisted = step.putArray("accepted");
        accepted.forEach(persisted::add);
        return step;
    }

    /**
     * Supplies an input file and native Track credentials to a bounded real sink job.
     *
     * <p>Each scenario consumes its own fixture file and exact Track reply script.
     */
    private static final class Target {
        final String name;
        final boolean event;
        final int batch;
        String region = "US";
        String config = "/customerio-sink.conf";
        int deadline = 70000;

        Target(String name, boolean event, int batch) {
            this.name = name;
            this.event = event;
            this.batch = batch;
        }

        String[] variables() {
            return new String[] {
                "api.input=" + name,
                "api.operation=" + (event ? "person_event" : "person_identify"),
                "api.batch=" + batch,
                "api.region=" + region,
                "api.certificate=" + trust,
                "api.deadline=" + deadline,
                "api.read_timeout=60000",
                "api.username=" + CustomerIOPeer.SITE_ID,
                "api.password=" + CustomerIOPeer.TRACK_KEY
            };
        }
    }

    private void assertSearch(Settings s, List<ObjectNode> steps, JsonNode... records)
            throws Exception {
        program(s.name, steps);
        success(run(s));
        consumed(s.name, steps.size());
        assertRows(s.name, List.of(records));
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        // Keep the partial response open through both observation waits and the savepoint command.
        s.request = 120000;
        s.operation = 130000;
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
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
        return engine.executeJob(settings.file(), jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        assertSafeFailure(result, reason);
        consumed(settings.name, steps.size());
        assertRows(settings.name, List.of());
    }

    private static void assertSafeFailure(Container.ExecResult result, String reason) {
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(CustomerIOPeer.SECRET), "token leaked");
        assertFalse(output.contains(CustomerIOPeer.TRACK_KEY), "Track key leaked");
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
                                "CN=" + hostname.split(",")[0],
                                "-ext",
                                "SAN=dns:" + hostname,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                CustomerIOPeer.PASSWORD,
                                "-keypass",
                                CustomerIOPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CustomerIOPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/customerio-peer/" + name + ".pem";
    }

    /**
     * Allocates unique output and request scope for one real engine job.
     *
     * <p>Distinct paths isolate independently submitted jobs and their persisted rows.
     */
    private static final class Settings {
        final String name, resource;
        String token = CustomerIOPeer.SECRET, trust = CustomerIOIT.trust;
        String config = "/customerio-source.conf", region = "US";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int pages = 10000, size = 100;
        String start = "2024-01-01T00:00:00Z", end = "2024-01-02T23:59:59Z";
        long watermark = 0;

        Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        String file() {
            return config;
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name, "api.resource=" + resource, "api.token=" + token,
                "api.certificate=" + trust, "api.region=" + region, "api.read_timeout=" + request,
                "api.deadline=" + operation, "api.attempts=" + attempts, "api.bytes=" + bytes,
                "api.pages=" + pages, "api.size=" + size, "api.start=" + start,
                "api.end=" + end, "api.watermark=" + watermark
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/customerio-peer";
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
            container.withExtraHost(CustomerIOPeer.APP_US, "127.0.0.1");
            for (String host :
                    List.of(
                            CustomerIOPeer.APP_EU,
                            CustomerIOPeer.TRACK_US,
                            CustomerIOPeer.TRACK_EU,
                            "customerio-trap.invalid")) {
                container.withExtraHost(host, "127.0.0.1");
            }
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
                stage(container, CustomerIOPeer.class);
                stage(container, CustomerIORecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java CustomerIO fixture", failure);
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
                    CustomerIOPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/customerio-source.conf",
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
                    CustomerIORecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/customerio-" + name;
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
