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
package org.apache.seatunnel.e2e.connector.configcat;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatRecoveryProbe;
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
 * Verifies native ConfigCat reads through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures cover Public, Demo and Pro hosts, whole-object chart records and bounded
 * daily snapshots with checkpoint-safe date advancement.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ConfigCatIT extends TestSuiteBase {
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
        trust = identity("trusted", ConfigCatPeer.HOST);
        wrongTrust = identity("untrusted", ConfigCatPeer.HOST);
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

    private static final String ORG1 = "00000000-0000-4000-8000-000000000001",
            ORG2 = "00000000-0000-4000-8000-000000000002",
            PRODUCT1 = "00000000-0000-4000-8000-000000000011",
            PRODUCT2 = "00000000-0000-4000-8000-000000000012",
            ENV = "00000000-0000-4000-8000-000000000021";
    private static final String EXTRA =
            ",\"nullable\":null,\"unicode\":\"\u6570\u636e\",\"nested\":{\"array\":[false,null,[1,2]],\"big\":9223372036854775808,\"decimal\":123456789012345678.12345678900}";

    @Test
    void exportsAllFiveUnpagedResourcesWithExactNativeIdentitiesAndParentColumns()
            throws Exception {
        for (String resource :
                List.of(
                        "organizations",
                        "organization_members",
                        "products",
                        "tags",
                        "environments")) {
            Settings s = new Settings("all-" + resource, resource);
            List<ObjectNode> steps = new ArrayList<>();
            String row, id, parent = null;
            switch (resource) {
                case "organizations":
                    id = ORG1;
                    row = organization(id, EXTRA);
                    steps.add(orgs(row));
                    break;
                case "products":
                    id = PRODUCT1;
                    row = product(id, EXTRA);
                    steps.add(products(row));
                    break;
                case "organization_members":
                    id = "opaque-user";
                    parent = ORG1;
                    row = member(id, EXTRA);
                    steps.add(orgs(organization(ORG1, "")));
                    steps.add(members(ORG1, row));
                    break;
                case "tags":
                    id = "42";
                    parent = PRODUCT1;
                    row = tag("42", EXTRA);
                    steps.add(products(product(PRODUCT1, "")));
                    steps.add(tags(PRODUCT1, row));
                    break;
                default:
                    id = ENV;
                    parent = PRODUCT1;
                    row = environment(id, EXTRA);
                    steps.add(products(product(PRODUCT1, "")));
                    steps.add(environments(PRODUCT1, row));
            }
            program(s.name, steps);
            success(run(s));
            consumed(s.name, steps.size());
            assertRows(s.name, List.of(expected(id, parent, row)));
        }
    }

    @Test
    void keepsEqualUsersAndTagsDistinctAcrossTheirDiscoveredParentScopes() throws Exception {
        Settings users = new Settings("two-orgs", "organization_members");
        String a = member("same-user", ",\"name\":\"one\""),
                b = member("same-user", ",\"name\":\"two\"");
        program(
                users.name,
                List.of(
                        orgs(organization(ORG1, ""), organization(ORG2, "")),
                        members(ORG1, a),
                        members(ORG2, b)));
        success(run(users));
        consumed(users.name, 3);
        assertRows(
                users.name,
                List.of(expected("same-user", ORG1, a), expected("same-user", ORG2, b)));
        Settings tags = new Settings("two-products", "tags");
        String first = tag("7", ",\"marker\":\"one\""),
                second = tagForProduct(PRODUCT2, "7", ",\"marker\":\"two\"");
        program(
                tags.name,
                List.of(
                        products(product(PRODUCT1, ""), product(PRODUCT2, "")),
                        tags(PRODUCT1, first),
                        tags(PRODUCT2, second)));
        success(run(tags));
        consumed(tags.name, 3);
        assertRows(
                tags.name,
                List.of(expected("7", PRODUCT1, first), expected("7", PRODUCT2, second)));
    }

    @Test
    void projectsSignedTagInt64AsExactStringsAndRetainsOpaqueUnicodeUserIds() throws Exception {
        Settings s = new Settings("integer-tags", "tags");
        String min = tag("-9223372036854775808", EXTRA), max = tag("9223372036854775807", "");
        program(s.name, List.of(products(product(PRODUCT1, "")), tags(PRODUCT1, min, max)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(
                        expected("-9223372036854775808", PRODUCT1, min),
                        expected("9223372036854775807", PRODUCT1, max)));
        Settings user = new Settings("opaque-user", "organization_members");
        String id = "\u7528\u6237/opaque?key=value", row = member(id, EXTRA);
        program(user.name, List.of(orgs(organization(ORG1, "")), members(ORG1, row)));
        success(run(user));
        consumed(user.name, 2);
        assertRows(user.name, List.of(expected(id, ORG1, row)));
    }

    @Test
    void preservesUppercaseUuidTextAndNeverFollowsEmbeddedLinksOrOrganizations() throws Exception {
        String upper = "ABCDEFAB-1234-4234-8234-ABCDEFABCDEF";
        Settings s = new Settings("uuid-text", "environments");
        String row =
                environmentForProduct(
                        upper,
                        ENV,
                        ",\"organization\":{\"organizationId\":\"different\"},\"href\":\"https://configcat-trap.invalid/private\"");
        program(
                s.name,
                List.of(
                        products(
                                product(
                                        upper,
                                        ",\"href\":\"https://configcat-trap.invalid/products\"")),
                        environments(upper, row)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected(ENV, upper, row)));
    }

    @Test
    void readsLongUnpagedArraysWithoutInventedLimitsOrContinuationRequests() throws Exception {
        Settings s = new Settings("unpaged-1033", "organizations");
        List<String> rows = new ArrayList<>();
        List<JsonNode> expected = new ArrayList<>();
        for (int i = 0; i < 1033; i++) {
            String id = String.format("00000000-0000-4000-8000-%012d", i),
                    row = organization(id, "");
            rows.add(row);
            expected.add(expected(id, null, row));
        }
        program(s.name, List.of(orgs(rows.toArray(new String[0]))));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, expected);
    }

    @Test
    void completesEmptyDirectAndParentInventoriesAndContinuesEmptyChildCollections()
            throws Exception {
        for (String resource :
                List.of(
                        "organizations",
                        "products",
                        "organization_members",
                        "tags",
                        "environments")) {
            Settings s = new Settings("empty-" + resource, resource);
            ObjectNode empty =
                    resource.equals("organizations") || resource.equals("organization_members")
                            ? orgs()
                            : products();
            program(s.name, List.of(empty));
            success(run(s));
            consumed(s.name, 1);
            assertRows(s.name, List.of());
        }
        Settings s = new Settings("empty-child", "organization_members");
        String row = member("user", EXTRA);
        program(
                s.name,
                List.of(
                        orgs(organization(ORG1, ""), organization(ORG2, "")),
                        members(ORG1),
                        members(ORG2, row)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("user", ORG2, row)));
    }

    @Test
    void retainsSparseRecordsAsDefensiveCompatibilityWhenTheirNativeIdentityRemainsValid()
            throws Exception {
        Settings s = new Settings("sparse-compatibility", "organizations");
        String row = "{\"organizationId\":\"" + ORG1 + "\"}";
        program(s.name, List.of(orgs(row)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(ORG1, null, row)));
    }

    @Test
    void rejectsOrganizationMemberEnvelopeAliasesRatherThanSilentlySkippingTheirData()
            throws Exception {
        Settings s = new Settings("wrong-member-envelope", "organization_members");
        fails(
                s,
                List.of(
                        orgs(organization(ORG1, "")),
                        members(ORG1)
                                .put(
                                        "response",
                                        "{\"admins\":[],\"members\":[],\"billingManagers\":[]}")),
                "ConfigCat");
        for (String body : List.of("{}", "null", "[null]", "[7]", "[\"string\"]")) {
            Settings bad = new Settings("shape-" + Math.abs(body.hashCode()), "organizations");
            fails(bad, List.of(orgs().put("response", body)), "ConfigCat");
        }
    }

    @Test
    void validatesAllNativePathIdsBeforeDescendingOrPublishingAnyListPrefix() throws Exception {
        for (String id :
                List.of(
                        "",
                        "..",
                        "other/parent",
                        "%2e%2e",
                        "not-a-uuid",
                        "00000000-0000-0000-0000-00000000000")) {
            Settings s =
                    new Settings("bad-parent-" + Math.abs(id.hashCode()), "organization_members");
            fails(s, List.of(orgs(organization(id, ""))), "ConfigCat");
        }
        Settings late = new Settings("bad-late-id", "organizations");
        fails(late, List.of(orgs(organization(ORG1, EXTRA), "{}")), "ConfigCat");
        Settings env = new Settings("bad-environment", "environments");
        fails(
                env,
                List.of(
                        products(product(PRODUCT1, "")),
                        environments(PRODUCT1, environment("bad", EXTRA))),
                "ConfigCat");
    }

    @Test
    void rejectsWrongTypedTagIdsAndMissingOrControlUserIds() throws Exception {
        for (String id : List.of("\"7\"", "7.0", "9223372036854775808", "null")) {
            Settings s = new Settings("bad-tag-" + Math.abs(id.hashCode()), "tags");
            fails(
                    s,
                    List.of(products(product(PRODUCT1, "")), tags(PRODUCT1, tag(id, ""))),
                    "ConfigCat");
        }
        for (String row :
                List.of("{}", "{\"userId\":7}", member("", ""), "{\"userId\":\"line\\nfeed\"}")) {
            Settings s =
                    new Settings("bad-user-" + Math.abs(row.hashCode()), "organization_members");
            fails(s, List.of(orgs(organization(ORG1, "")), members(ORG1, row)), "ConfigCat");
        }
    }

    @Test
    void rejectsTheIndependentCollectionAndResponseRowBudgetsWithoutTruncation() throws Exception {
        Settings s = new Settings("collection-cap", "tags");
        s.collections = 1;
        fails(s, List.of(products(product(PRODUCT1, ""))), "max_collections");
        Settings many = new Settings("row-cap", "tags");
        List<String> values = new ArrayList<>();
        for (int i = 0; i < 100001; i++) values.add("{\"tagId\":" + i + "}");
        fails(
                many,
                List.of(
                        products(product(PRODUCT1, "")),
                        tags(PRODUCT1, values.toArray(new String[0]))),
                "row limit");
    }

    @Test
    void neverTurnsInaccessibleDiscoveredParentsIntoEmptySuccess() throws Exception {
        for (int status : new int[] {401, 403, 404}) {
            Settings s = new Settings("inaccessible-" + status, "tags");
            s.attempts = 3;
            fails(
                    s,
                    List.of(
                            products(product(PRODUCT1, "")),
                            tags(PRODUCT1)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "ConfigCat");
        }
    }

    @Test
    void masksBasicCredentialsAndValidatesTheirExactEncodingBoundariesBeforeHttp()
            throws Exception {
        Settings colon = new Settings("username-colon", "organizations");
        colon.username = "user:extra";
        fails(colon, List.of(), "username");
        Settings empty = new Settings("empty-password", "organizations");
        empty.password = "";
        fails(empty, List.of(), "password");
        Settings resource = new Settings("unknown-resource", "bad");
        fails(resource, List.of(), "resource");
        Settings cap = new Settings("invalid-cap", "organizations");
        cap.collections = 0;
        fails(cap, List.of(), "max_collections");
        Settings s = new Settings("password-colon", "organizations");
        String row = organization(ORG1, EXTRA);
        program(s.name, List.of(orgs(row)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(ORG1, null, row)));
    }

    @Test
    void honorsIntegerAndHttpDateRetryAfterWithoutInterpretingAnUndefinedResetUnit()
            throws Exception {
        for (boolean date : new boolean[] {false, true}) {
            Settings s = new Settings("retry-" + (date ? "date" : "seconds"), "organizations");
            s.attempts = 2;
            ObjectNode limited = orgs().put("status", 429).put("X-Rate-Limit-Reset", "9999999999");
            if (date) limited.put("retry_after_date_seconds", 3);
            else limited.put("Retry-After", "1");
            program(s.name, List.of(limited, orgs()));
            success(run(s));
            consumed(s.name, 2);
            delayAtLeast(s.name, date ? 2000 : 1000);
            assertRows(s.name, List.of());
        }
        Settings budget = new Settings("retry-deadline", "organizations");
        budget.attempts = 2;
        budget.operation = 1500;
        fails(budget, List.of(orgs().put("status", 429).put("Retry-After", "5")), "ConfigCat");
    }

    @Test
    void retriesOnlyTransientReadFailuresWithinTheirConfiguredAttemptBudget() throws Exception {
        Settings s = new Settings("temporary", "organizations");
        s.attempts = 2;
        program(s.name, List.of(orgs().put("status", 503), orgs()));
        success(run(s));
        consumed(s.name, 2);
        Settings read = new Settings("disconnected", "organizations");
        read.attempts = 2;
        program(read.name, List.of(orgs().put("mode", "disconnect"), orgs()));
        success(run(read));
        consumed(read.name, 2);
        Settings failed = new Settings("retry-exhausted", "organizations");
        failed.attempts = 2;
        fails(failed, List.of(orgs().put("status", 503), orgs().put("status", 503)), "ConfigCat");
    }

    @Test
    void preservesGzipAndEnforcesIndependentWireAndDecodedResponseLimits() throws Exception {
        Settings s = new Settings("gzip", "organizations");
        String row = organization(ORG1, EXTRA);
        program(s.name, List.of(orgs(row).put("mode", "gzip")));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(ORG1, null, row)));
        for (String mode : List.of("json", "gzip")) {
            Settings small = new Settings("oversize-" + mode, "organizations");
            small.bytes = 1024;
            fails(
                    small,
                    List.of(
                            orgs(organization(ORG1, ",\"padding\":\"" + "x".repeat(4096) + "\""))
                                    .put("mode", mode)),
                    "ConfigCat");
        }
    }

    @Test
    void rejectsDuplicateTrailingMalformedAndInvalidUtf8BeforePublishingAnyNativeObject()
            throws Exception {
        for (String body :
                List.of(
                        "[broken",
                        "[] {}",
                        "[{\"organizationId\":\""
                                + ORG1
                                + "\",\"organizationId\":\""
                                + ORG2
                                + "\"}]")) {
            Settings s = new Settings("bad-json-" + Math.abs(body.hashCode()), "organizations");
            fails(s, List.of(orgs().put("response", body)), "ConfigCat");
        }
        Settings utf = new Settings("utf8", "organizations");
        fails(
                utf,
                List.of(
                        orgs().put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '[',
                                                            '"',
                                                            (byte) 0xc3,
                                                            (byte) 0x28,
                                                            '"',
                                                            ']'
                                                        }))),
                "ConfigCat");
        fails(
                new Settings("encoding", "organizations"),
                List.of(orgs().put("encoding", "br")),
                "ConfigCat");
    }

    @Test
    void verifiesTrustAndHostnameAndNeverForwardsBasicCredentialsAcrossARedirect()
            throws Exception {
        Settings ca = new Settings("wrong-ca", "organizations");
        ca.trust = wrongTrust;
        fails(ca, List.of(), "ConfigCat");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san", "organizations");
            san.trust = wrongNameTrust;
            fails(san, List.of(), "ConfigCat");
        } finally {
            selectIdentity("trusted");
        }
        fails(
                new Settings("redirect", "organizations"),
                List.of(orgs().put("status", 302).put("mode", "redirect")),
                "ConfigCat");
    }

    @Test
    void closesContinuousResponseTrafficAtTheOverallDeadline() throws Exception {
        Settings s = new Settings("deadline", "organizations");
        s.request = 2000;
        s.operation = 3000;
        fails(s, List.of(orgs().put("mode", "trickle")), "ConfigCat");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0)),
                end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(end - start < 6000);
    }

    @Test
    void cancelsARealJobWithoutPublishingItsIncompleteNativeArray() throws Exception {
        Settings s = new Settings("cancel", "organizations");
        program(s.name, List.of(orgs(organization(ORG1, EXTRA)).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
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
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresThePendingChildAfterRevalidatingItsEntireParentInventory() throws Exception {
        Settings s = new Settings("parent-savepoint", "organization_members");
        String a = member("same-user", ",\"phase\":\"committed\""),
                b = member("same-user", ",\"phase\":\"pending\"");
        ObjectNode inventory = orgs(organization(ORG1, ""), organization(ORG2, ""));
        String id =
                saveBlocked(
                        s,
                        List.of(
                                inventory,
                                members(ORG1, a),
                                members(ORG2, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected("same-user", ORG1, a)));
        program("parent-restored", List.of(inventory, members(ORG2, b)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("parent-restored", 2);
        assertRows(s.name, List.of(expected("same-user", ORG1, a), expected("same-user", ORG2, b)));
    }

    @Test
    void reissuesAnIncompleteDirectArrayWithoutDuplicatingCommittedRows() throws Exception {
        Settings s = new Settings("direct-savepoint", "organizations");
        String row = organization(ORG1, EXTRA);
        String id = saveBlocked(s, List.of(orgs(row).put("mode", "partial")));
        assertRows(s.name, List.of());
        program("direct-restored", List.of(orgs(row)));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("direct-restored", 1);
        assertRows(s.name, List.of(expected(ORG1, null, row)));
    }

    @Test
    void restoresATerminalSourceWithoutAuthenticatedTrafficOrDuplicateCommittedRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint", "organizations");
        String row = organization(ORG1, EXTRA);
        List<JsonNode> wanted = List.of(expected(ORG1, null, row));
        program(s.name, List.of(orgs(row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(
                        () -> engine.executeJob("/configcat-terminal.conf", id, s.variables()));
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
                        () -> engine.restoreJob("/configcat-terminal.conf", id, s.variables()));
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
    void serializes32Of33ChildRecordsAndRejectsChangedParentsAndRawPrefixes() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; i++)
            rows.add("{\"tagId\":" + i + ",\"description\":\"synthetic-response-record\"}");
        for (String mode :
                List.of("resume", "changed-prefix", "changed-suffix", "changed-parent")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-prefix") || mode.equals("changed-suffix")) {
                int at = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(at, replay.get(at).replace("synthetic-response-record", "changed"));
            }
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    products(product(PRODUCT1, "")),
                                    tags(PRODUCT1, rows.toArray(new String[0])),
                                    products(
                                            product(
                                                    PRODUCT1,
                                                    mode.equals("changed-parent")
                                                            ? ",\"changed\":true"
                                                            : ""))));
            if (!mode.equals("changed-parent"))
                steps.add(tags(PRODUCT1, replay.toArray(new String[0])));
            String name = "probe-" + mode;
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String organization(String id, String extra) {
        return "{\"organizationId\":\"" + id + "\",\"name\":\"Organization\"" + extra + "}";
    }

    private static String product(String id, String extra) {
        return "{\"organization\":"
                + organization(ORG1, "")
                + ",\"productId\":\""
                + id
                + "\",\"name\":\"Product\",\"description\":null,\"order\":0,\"reasonRequired\":false,\"approveRequired\":true"
                + extra
                + "}";
    }

    private static String member(String id, String extra) {
        return "{\"userId\":\""
                + id
                + "\",\"fullName\":\"Member\",\"email\":\"member@example.invalid\",\"twoFactorEnabled\":true"
                + extra
                + "}";
    }

    private static String tag(String number, String extra) {
        return tagForProduct(PRODUCT1, number, extra);
    }

    private static String tagForProduct(String parent, String number, String extra) {
        return "{\"product\":"
                + product(parent, "")
                + ",\"tagId\":"
                + number
                + ",\"name\":\"Tag\",\"color\":null"
                + extra
                + "}";
    }

    private static String environment(String id, String extra) {
        return environmentForProduct(PRODUCT1, id, extra);
    }

    private static String environmentForProduct(String parent, String id, String extra) {
        return "{\"product\":"
                + product(parent, "")
                + ",\"environmentId\":\""
                + id
                + "\",\"name\":\"Environment\",\"color\":null,\"description\":null,\"order\":0,\"reasonRequired\":false,\"approveRequired\":true"
                + extra
                + "}";
    }

    private static ObjectNode get(String path, String... rows) {
        return JSON.createObjectNode()
                .put("path", path)
                .put("response", "[" + String.join(",", rows) + "]");
    }

    private static ObjectNode orgs(String... rows) {
        return get("/v1/organizations", rows);
    }

    private static ObjectNode products(String... rows) {
        return get("/v1/products", rows);
    }

    private static ObjectNode members(String parent, String... rows) {
        return get("/v1/organizations/" + parent + "/members", rows);
    }

    private static ObjectNode tags(String parent, String... rows) {
        return get("/v1/products/" + parent + "/tags", rows);
    }

    private static ObjectNode environments(String parent, String... rows) {
        return get("/v1/products/" + parent + "/environments", rows);
    }

    private static JsonNode expected(String id, String parent, String payload) throws IOException {
        ObjectNode row = JSON.createObjectNode().put("entity_id", id).put("parent_id", parent);
        row.set("data", JSON.readTree(payload));
        return row;
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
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
        return engine.executeJob(settings.file(), jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(ConfigCatPeer.USERNAME), "username leaked");
        assertFalse(output.contains(ConfigCatPeer.SECRET), "client secret leaked");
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
                                ConfigCatPeer.PASSWORD,
                                "-keypass",
                                ConfigCatPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, ConfigCatPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/configcat-peer/" + name + ".pem";
    }

    /**
     * Supplies a read-only collection and synthetic Basic credentials to the actual engine.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name, resource;
        String username = ConfigCatPeer.USERNAME,
                password = ConfigCatPeer.SECRET,
                trust = ConfigCatIT.trust,
                config = "/configcat.conf";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608, collections = 10000;

        Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        String file() {
            return config;
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.resource=" + resource,
                "api.username=" + username,
                "api.password=" + password,
                "api.certificate=" + trust,
                "api.read_timeout=" + request,
                "api.deadline=" + operation,
                "api.attempts=" + attempts,
                "api.bytes=" + bytes,
                "api.collections=" + collections
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/configcat-peer";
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
            container.withExtraHost(ConfigCatPeer.HOST, "127.0.0.1");
            container.withExtraHost("configcat-trap.invalid", "127.0.0.1");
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
                stage(container, ConfigCatPeer.class);
                stage(container, ConfigCatRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java ConfigCat fixture", failure);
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
                    ConfigCatPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/configcat.conf",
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
                    ConfigCatRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/configcat-" + name;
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
