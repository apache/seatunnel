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
package org.apache.seatunnel.e2e.connector.coda;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.coda.CodaRecoveryProbe;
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
 * Verifies native Coda reads through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent literal fixtures cover all nine collections, document ancestry, variable page
 * limits, token-only continuations and exact five-column native records.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CodaIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final String BASE = "/apis/v1";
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
        trust = identity("trusted", CodaPeer.HOST);
        wrongTrust = identity("untrusted", CodaPeer.HOST);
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

    @Test
    void acceptsMissingNullAndEmptyTerminalTokensWithoutRequiringALegacyLink() throws Exception {
        String row = document("D1", EXTRA);
        for (String form : List.of("missing", "null", "empty")) {
            Settings s = new Settings("terminal-metadata-" + form, "docs");
            ObjectNode reply = JSON.createObjectNode();
            reply.putArray("items").add(JSON.readTree(row));
            if (form.equals("null")) {
                reply.putNull("nextPageToken");
                reply.putNull("nextPageLink");
            } else if (form.equals("empty")) {
                reply.put("nextPageToken", "");
                reply.put("nextPageLink", "");
            }
            program(s.name, List.of(docs(row).put("response", reply.toString())));
            success(run(s));
            consumed(s.name, 1);
            assertRows(s.name, List.of(expected("D1", null, null, null, row)));
        }
    }

    @Test
    void exportsAllNineCollectionsWithExactNativeObjectsAndDiscoveredAncestry() throws Exception {
        for (String resource :
                List.of(
                        "docs",
                        "categories",
                        "permissions",
                        "pages",
                        "tables",
                        "formulas",
                        "controls",
                        "rows",
                        "content")) {
            Settings s = new Settings("all-" + resource, resource);
            List<ObjectNode> steps = new ArrayList<>();
            String row;
            String doc = null, table = null, page = null, id = "native";
            if (resource.equals("categories")) {
                row = "{\"name\":\"Project Management\"" + EXTRA + "}";
                id = "Project Management";
                steps.add(get("/categories", "", null, null, row));
            } else if (resource.equals("docs")) {
                row = document("D1", EXTRA);
                id = "D1";
                steps.add(get("/docs", "", null, null, row));
            } else {
                doc = "D1";
                steps.add(docs(document("D1", "")));
                if (resource.equals("rows")) {
                    table = "T1";
                    id = "R1";
                    row = nativeRow(id, EXTRA);
                    steps.add(child("D1", "tables", entity("T1", "")));
                    steps.add(rows("D1", "T1", "", null, row));
                } else if (resource.equals("content")) {
                    page = "P1";
                    id = "line-one";
                    row = line(id, "Native paragraph\n第二行");
                    steps.add(child("D1", "pages", entity("P1", "")));
                    steps.add(content("D1", "P1", "contentFormat=plainText", null, row));
                } else {
                    row = entity(id, EXTRA);
                    steps.add(child("D1", resource, row));
                }
            }
            program(s.name, steps);
            success(run(s));
            consumed(s.name, steps.size());
            assertRows(s.name, List.of(expected(id, doc, table, page, row)));
        }
    }

    @Test
    void readsEveryDocumentAndEveryTableWithoutDeduplicatingIdsAcrossScopes() throws Exception {
        Settings s = new Settings("nested-inventory", "rows");
        String a = nativeRow("same", ",\"name\":\"first\""),
                b = nativeRow("same", ",\"name\":\"second\""),
                c = nativeRow("same", ",\"name\":\"third\"");
        program(
                s.name,
                List.of(
                        docs(document("D1", ""), document("D2", "")),
                        child("D1", "tables", entity("T1", ""), entity("T2", "")),
                        rows("D1", "T1", "", null, a),
                        rows("D1", "T2", "", null, b),
                        child("D2", "tables", entity("T1", "")),
                        rows("D2", "T1", "", null, c)));
        success(run(s));
        consumed(s.name, 6);
        assertRows(
                s.name,
                List.of(
                        expected("same", "D1", "T1", null, a),
                        expected("same", "D1", "T2", null, b),
                        expected("same", "D2", "T1", null, c)));
    }

    @Test
    void retainsRepeatedAnonymousContentAsDefensiveCompatibilityWithoutInventedIds()
            throws Exception {
        Settings s = new Settings("anonymous-content", "content");
        String anonymous = line(null, "Repeated line"),
                withNull =
                        "{\"id\":null,\"type\":\"line\",\"itemContent\":{\"style\":\"paragraph\",\"format\":\"plainText\",\"content\":\"Null native id\"}}";
        program(
                s.name,
                List.of(
                        docs(document("D1", "")),
                        child("D1", "pages", entity("P1", "")),
                        content(
                                "D1",
                                "P1",
                                "contentFormat=plainText",
                                null,
                                anonymous,
                                anonymous,
                                withNull)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected(null, "D1", null, "P1", anonymous),
                        expected(null, "D1", null, "P1", anonymous),
                        expected(null, "D1", null, "P1", withNull)));
    }

    @Test
    void continuesEmptyAndShortTokenPagesAndEncodesOpaqueValuesExactlyOnce() throws Exception {
        Settings s = new Settings("token-pages", "docs");
        String token = "https://coda-trap.invalid/?secret=+/=&next";
        String a = document("D1", EXTRA), b = document("D2", "");
        program(
                s.name,
                List.of(
                        get("/docs", "", token, null),
                        get("/docs", "pageToken=" + encode(token), "second", null, a),
                        get("/docs", "pageToken=second", null, null, b)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(expected("D1", null, null, null, a), expected("D2", null, null, null, b)));
    }

    @Test
    void acceptsScopedLegacyNextPageLinksButRebuildsOnlyTheirSingleTokenQuery() throws Exception {
        for (String prefix : List.of("https://coda.io", "")) {
            String token = "opaque+/%25=&";
            Settings s =
                    new Settings("link-" + (prefix.isEmpty() ? "relative" : "absolute"), "docs");
            String a = document("D1", ""), b = document("D2", EXTRA);
            String link =
                    prefix
                            + "/apis/v1/docs?limit=999&ignored=never-forward&pageToken="
                            + encode(token);
            program(
                    s.name,
                    List.of(
                            get("/docs", "", null, link, a),
                            get("/docs", "pageToken=" + encode(token), null, null, b)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(
                    s.name,
                    List.of(
                            expected("D1", null, null, null, a),
                            expected("D2", null, null, null, b)));
        }
    }

    @Test
    void verifiesMatchingTokenAndLinkMetadataAndTreatsRawLinkPlusAsALiteralPlus() throws Exception {
        Settings s = new Settings("matching-link", "docs");
        String a = document("D1", ""), b = document("D2", "");
        program(
                s.name,
                List.of(
                        get("/docs", "", "A+B", "https://coda.io/apis/v1/docs?pageToken=A+B", a),
                        get("/docs", "pageToken=A%2BB", null, null, b)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(expected("D1", null, null, null, a), expected("D2", null, null, null, b)));
    }

    @Test
    void rejectsForeignChangedScopeMalformedAndContradictoryContinuationLinksBeforeRows()
            throws Exception {
        List<String> bad =
                List.of(
                        "https://coda-trap.invalid/apis/v1/docs?pageToken=A",
                        "//coda.io/apis/v1/docs?pageToken=A",
                        "http://coda.io/apis/v1/docs?pageToken=A",
                        "https://secret@coda.io/apis/v1/docs?pageToken=A",
                        "https://coda.io:444/apis/v1/docs?pageToken=A",
                        "https://coda.io/apis/v1/docs/other?pageToken=A",
                        "https://coda.io/apis/v1/docs?pageToken=A#fragment",
                        "https://coda.io/apis/v1/docs?pageToken=A&pageToken=B",
                        "https://coda.io/apis/v1/docs?limit=5",
                        "https://coda.io/apis/v1/docs?pageToken=%ZZ");
        for (int i = 0; i < bad.size(); i++) {
            Settings s = new Settings("bad-link-" + i, "docs");
            fails(s, List.of(get("/docs", "", null, bad.get(i), document("D1", ""))), "Coda");
            assertRows(s.name, List.of());
        }
        fails(
                new Settings("mismatched-link", "docs"),
                List.of(
                        get(
                                "/docs",
                                "",
                                "A",
                                "https://coda.io/apis/v1/docs?pageToken=B",
                                document("D1", ""))),
                "disagrees");
        fails(
                new Settings("child-link-scope", "rows"),
                List.of(
                        docs(document("D1", "")),
                        child("D1", "tables", entity("T1", "")),
                        get(
                                "/docs/D1/tables/T1/rows",
                                "",
                                null,
                                "https://coda.io/apis/v1/docs/D2/tables/T1/rows?pageToken=A",
                                nativeRow("R1", ""))),
                "current API collection");
    }

    @Test
    void keepsTokenHistoriesIndependentAcrossDocumentAndChildCollections() throws Exception {
        Settings s = new Settings("scoped-tokens", "pages");
        String a = entity("P1", ""), b = entity("P2", ""), c = entity("P1", EXTRA);
        program(
                s.name,
                List.of(
                        get("/docs", "", "same", null, document("D1", "")),
                        get("/docs/D1/pages", "", "same", null, a),
                        get("/docs/D1/pages", "pageToken=same", null, null, b),
                        get("/docs", "pageToken=same", null, null, document("D2", "")),
                        child("D2", "pages", c)));
        success(run(s));
        consumed(s.name, 5);
        assertRows(
                s.name,
                List.of(
                        expected("P1", "D1", null, null, a),
                        expected("P2", "D1", null, null, b),
                        expected("P1", "D2", null, null, c)));
    }

    @Test
    void carriesLimitsAndRichValuesOnlyOnEachFirstPageAndIgnoresNextSyncToken() throws Exception {
        Settings s = new Settings("rich-rows", "rows");
        s.config = "/coda-rich.conf";
        s.pageSize = 1000;
        String a = nativeRow("R1", EXTRA), b = nativeRow("R2", "");
        ObjectNode first = rows("D1", "T1", "limit=1000&valueFormat=rich", "next", a);
        first.put(
                "response",
                first.path("response")
                        .asText()
                        .replace(
                                "\"items\":",
                                "\"nextSyncToken\":\"https://coda-trap.invalid/private\",\"items\":"));
        program(
                s.name,
                List.of(
                        get("/docs", "limit=100", null, null, document("D1", "")),
                        get("/docs/D1/tables", "limit=1000", null, null, entity("T1", "")),
                        first,
                        rows("D1", "T1", "pageToken=next", null, b)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(
                s.name,
                List.of(expected("R1", "D1", "T1", null, a), expected("R2", "D1", "T1", null, b)));
    }

    @Test
    void capsContentRequestsAt500AndDropsPlainTextAndLimitWhenUsingItsOpaqueToken()
            throws Exception {
        Settings s = new Settings("content-cap", "content");
        s.config = "/coda-sized.conf";
        s.pageSize = 1000;
        String a = line("line-one", "first"), b = line("line-two", "second");
        program(
                s.name,
                List.of(
                        get("/docs", "limit=100", null, null, document("D1", "")),
                        get("/docs/D1/pages", "limit=1000", null, null, entity("P1", "")),
                        content("D1", "P1", "limit=500&contentFormat=plainText", "next", a),
                        content("D1", "P1", "pageToken=next", null, b)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(
                s.name,
                List.of(
                        expected("line-one", "D1", null, "P1", a),
                        expected("line-two", "D1", null, "P1", b)));
    }

    @Test
    void treatsCategoriesAsUnpagedAndRejectsNonemptyContinuationMetadata() throws Exception {
        Settings s = new Settings("categories", "categories");
        s.config = "/coda-sized.conf";
        s.pageSize = 1000;
        String row = "{\"name\":\"Engineering\"}";
        program(s.name, List.of(get("/categories", "", null, null, row)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("Engineering", null, null, null, row)));
        fails(
                new Settings("categories-token", "categories"),
                List.of(get("/categories", "", "next", null, row)),
                "categories");
        fails(
                new Settings("categories-link", "categories"),
                List.of(get("/categories", "", null, "/apis/v1/categories?pageToken=next", row)),
                "categories");
    }

    @Test
    void neverTruncatesActualRowsToTheRequestedLimitAndEnforcesItsIndependentSafetyCap()
            throws Exception {
        Settings s = new Settings("actual-rows", "docs");
        s.config = "/coda-sized.conf";
        s.pageSize = 1;
        String a = document("D1", ""), b = document("D2", "");
        program(s.name, List.of(get("/docs", "limit=1", null, null, a, b)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name,
                List.of(expected("D1", null, null, null, a), expected("D2", null, null, null, b)));
        List<String> many = new ArrayList<>();
        for (int i = 0; i < 10001; i++) {
            many.add(document("D" + i, ""));
        }
        fails(
                new Settings("safety-cap", "docs"),
                List.of(docs(many.toArray(new String[0]))),
                "row limit");
    }

    @Test
    void followsParentInventoriesInsteadOfEmbeddedPageChildrenAndHyperlinks() throws Exception {
        Settings s = new Settings("embedded-pages", "content");
        String page =
                entity(
                        "P1",
                        ",\"children\":[{\"id\":\"never-request-this\"}],\"href\":\"https://coda-trap.invalid/private\"");
        String row = line("line-one", "native paragraph");
        program(
                s.name,
                List.of(
                        docs(document("D1", "")),
                        child("D1", "pages", page),
                        content("D1", "P1", "contentFormat=plainText", null, row)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("line-one", "D1", null, "P1", row)));
    }

    @Test
    void rejectsMissingTypedUnsafeAndMalformedNativeIdentitiesBeforeDescending() throws Exception {
        for (String row :
                List.of(
                        "null",
                        "{}",
                        "{\"id\":7}",
                        entity("..", ""),
                        entity("other/doc", ""),
                        entity("%2e%2e", ""),
                        "{\"id\":\"back\\\\slash\"}")) {
            fails(
                    new Settings("bad-id-" + Math.abs(row.hashCode()), "rows"),
                    List.of(docs(row)),
                    "Coda");
        }
        fails(
                new Settings("category-id", "categories"),
                List.of(get("/categories", "", null, null, "{\"name\":7}")),
                "name");
    }

    @Test
    void failsEmptyInventoriesCleanlyAndNeverSkipsInaccessibleDiscoveredScopes() throws Exception {
        Settings s = new Settings("empty-docs", "rows");
        program(s.name, List.of(docs()));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of());
        for (int code : new int[] {403, 404, 410}) {
            fails(
                    new Settings("inaccessible-" + code, "rows"),
                    List.of(
                            docs(document("D1", "")),
                            child("D1", "tables", entity("T1", "")),
                            rows("D1", "T1", "", null)
                                    .put("status", code)
                                    .put("response", "private-provider-message")),
                    "Coda");
        }
    }

    @Test
    void rejectsTokenCyclesMalformedMetadataAndExhaustedParentPageBudgets() throws Exception {
        fails(
                new Settings("token-cycle", "docs"),
                List.of(
                        get("/docs", "", "A", null),
                        get("/docs", "pageToken=A", "B", null),
                        get("/docs", "pageToken=B", "A", null)),
                "repeated a page token");
        for (String reply :
                List.of(
                        "[]",
                        "{}",
                        "{\"items\":null}",
                        "{\"items\":[],\"nextPageToken\":7}",
                        "{\"items\":[],\"nextPageToken\":\"with space\"}")) {
            fails(
                    new Settings("bad-meta-" + Math.abs(reply.hashCode()), "docs"),
                    List.of(docs().put("response", reply)),
                    "Coda");
        }
        Settings s = new Settings("total-pages", "rows");
        s.pages = 2;
        fails(
                s,
                List.of(docs(document("D1", "")), child("D1", "tables", entity("T1", ""))),
                "max_pages");
    }

    @Test
    void honorsRetryAfterAndTheDocumentedSixSecondFallbackWithoutLeakingAuthorization()
            throws Exception {
        Settings s = new Settings("retry-after", "docs");
        s.attempts = 2;
        program(s.name, List.of(docs().put("status", 429).put("Retry-After", "1"), docs()));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 1000);
        Settings fallback = new Settings("six-second", "docs");
        fallback.attempts = 2;
        program(fallback.name, List.of(docs().put("status", 429), docs()));
        success(run(fallback));
        consumed(fallback.name, 2);
        delayAtLeast(fallback.name, 6000);
        Settings deadline = new Settings("retry-deadline", "docs");
        deadline.attempts = 2;
        deadline.operation = 2000;
        fails(deadline, List.of(docs().put("status", 429)), "Coda");
    }

    @Test
    void retriesOnlyTransientReadErrorsAndLeavesAuthenticationErrorsExplicit() throws Exception {
        Settings s = new Settings("transient", "docs");
        s.attempts = 2;
        program(s.name, List.of(docs().put("status", 503), docs()));
        success(run(s));
        consumed(s.name, 2);
        fails(new Settings("exhausted", "docs"), List.of(docs().put("status", 503)), "Coda");
        for (int code : new int[] {400, 401, 403, 404}) {
            Settings denied = new Settings("denied-" + code, "docs");
            denied.attempts = 3;
            fails(
                    denied,
                    List.of(docs().put("status", code).put("response", "private-provider-message")),
                    "Coda");
        }
    }

    @Test
    void preservesGzipAndRejectsWireDecodedUtf8DuplicateJsonAndTrailingTokenFailures()
            throws Exception {
        Settings s = new Settings("gzip", "docs");
        String row = document("D1", EXTRA);
        program(s.name, List.of(docs(row).put("mode", "gzip")));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("D1", null, null, null, row)));
        for (String mode : List.of("json", "gzip")) {
            Settings small = new Settings("size-" + mode, "docs");
            small.bytes = 1024;
            fails(
                    small,
                    List.of(
                            docs(document("D1", ",\"text\":\"" + "x".repeat(4096) + "\""))
                                    .put("mode", mode)),
                    "Coda");
        }
        for (String bad : List.of("{broken", "{\"items\":[]} {}", "{\"items\":[],\"items\":[]}")) {
            fails(
                    new Settings("bad-json-" + Math.abs(bad.hashCode()), "docs"),
                    List.of(docs().put("response", bad)),
                    "Coda");
        }
        fails(new Settings("encoding", "docs"), List.of(docs().put("encoding", "br")), "Coda");
        fails(
                new Settings("utf8", "docs"),
                List.of(
                        docs().put(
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
                "Coda");
    }

    @Test
    void validatesResourcesAuthAndRowsOnlyValueFormatOptionsBeforeAnyRequest() throws Exception {
        fails(new Settings("resource", "unknown"), List.of(), "resource");
        Settings s = new Settings("empty-token", "docs");
        s.token = " ";
        fails(s, List.of(), "token");
        s = new Settings("page-size", "docs");
        s.config = "/coda-sized.conf";
        s.pageSize = 1001;
        fails(s, List.of(), "page_size");
        s = new Settings("wrong-format", "rows");
        s.config = "/coda-rich.conf";
        s.format = "unsupported";
        s.pageSize = 2;
        fails(s, List.of(), "row_value_format");
        s = new Settings("format-scope", "docs");
        s.config = "/coda-rich.conf";
        s.pageSize = 2;
        fails(s, List.of(), "row_value_format");
    }

    @Test
    void verifiesCertificateTrustAndHostnameAndRefusesRedirectCredentialForwarding()
            throws Exception {
        Settings ca = new Settings("wrong-ca", "docs");
        ca.trust = wrongTrust;
        fails(ca, List.of(), "Coda");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san", "docs");
            san.trust = wrongNameTrust;
            fails(san, List.of(), "Coda");
        } finally {
            selectIdentity("trusted");
        }
        fails(
                new Settings("redirect", "docs"),
                List.of(docs().put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsContinuousBodyTrafficAndClosesItsSocketAtTheDeadline() throws Exception {
        Settings s = new Settings("deadline", "docs");
        s.request = 2000;
        s.operation = 3000;
        fails(s, List.of(docs().put("mode", "trickle")), "Coda");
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
        Settings s = new Settings("cancel", "docs");
        program(s.name, List.of(docs().put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/coda.conf", id, s.variables()));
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
    void restoresTheDocumentTokenWithoutReopeningItsCommittedFirstPage() throws Exception {
        Settings s = new Settings("docs-savepoint", "docs");
        String a = document("D1", ""), b = document("D2", "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                get("/docs", "", "next", null, a),
                                get("/docs", "pageToken=next", null, null, b)
                                        .put("mode", "partial")));
        program("docs-restored", List.of(get("/docs", "pageToken=next", null, null, b)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("docs-restored", 1);
        assertRows(
                s.name,
                List.of(expected("D1", null, null, null, a), expected("D2", null, null, null, b)));
    }

    @Test
    void restoresARowTokenAfterRevalidatingItsOriginalDocumentAndTablePages() throws Exception {
        Settings s = new Settings("row-savepoint", "rows");
        String a = nativeRow("R1", ""), b = nativeRow("R2", "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                docs(document("D1", "")),
                                child("D1", "tables", entity("T1", "")),
                                rows("D1", "T1", "", "next", a),
                                rows("D1", "T1", "pageToken=next", null, b)
                                        .put("mode", "partial")));
        program(
                "row-restored",
                List.of(
                        docs(document("D1", "")),
                        child("D1", "tables", entity("T1", "")),
                        rows("D1", "T1", "pageToken=next", null, b)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("row-restored", 3);
        assertRows(
                s.name,
                List.of(expected("R1", "D1", "T1", null, a), expected("R2", "D1", "T1", null, b)));
    }

    @Test
    void restoresBetweenDocumentsAndRetainsRepeatedTableAndRowIdsInTheirNativeScopes()
            throws Exception {
        Settings s = new Settings("parent-savepoint", "rows");
        String a = nativeRow("same", ",\"name\":\"first\""),
                b = nativeRow("same", ",\"name\":\"second\"");
        ObjectNode inventory = docs(document("D1", ""), document("D2", ""));
        String id =
                saveBlocked(
                        s,
                        List.of(
                                inventory,
                                child("D1", "tables", entity("T1", "")),
                                rows("D1", "T1", "", null, a),
                                child("D2", "tables", entity("T1", "")).put("mode", "partial")));
        program(
                "parent-restored",
                List.of(
                        docs(document("D1", ""), document("D2", "")),
                        child("D2", "tables", entity("T1", "")),
                        rows("D2", "T1", "", null, b)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("parent-restored", 3);
        assertRows(
                s.name,
                List.of(
                        expected("same", "D1", "T1", null, a),
                        expected("same", "D2", "T1", null, b)));
    }

    @Test
    void restoresATerminalSourceWithoutAuthenticatedTrafficOrDuplicateCommittedRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint", "categories");
        String row = "{\"name\":\"Engineering\"}";
        List<JsonNode> wanted = List.of(expected("Engineering", null, null, null, row));
        program(s.name, List.of(get("/categories", "", null, null, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/coda-terminal.conf", id, s.variables()));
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
                tasks.submit(() -> engine.restoreJob("/coda-terminal.conf", id, s.variables()));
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
    void serializes32Of33RowsAndRejectsChangedParentsPublishedSuffixOrContinuation()
            throws Exception {
        List<String> values = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            values.add(entity("R" + i, ",\"description\":\"synthetic-response-record\""));
        }
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "changed-parent",
                        "changed-token")) {
            List<String> replay = new ArrayList<>(values);
            if (mode.equals("changed-prefix") || mode.equals("changed-suffix")) {
                int at = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(at, replay.get(at).replace("R" + at, "changed"));
            }
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    docs(document("D1", "")),
                                    child("D1", "tables", entity("T1", "")),
                                    rows("D1", "T1", "", null, values.toArray(new String[0])),
                                    docs(
                                            document(
                                                    "D1",
                                                    mode.equals("changed-parent")
                                                            ? ",\"changed\":true"
                                                            : ""))));
            if (!mode.equals("changed-parent")) {
                steps.add(child("D1", "tables", entity("T1", "")));
                steps.add(
                        rows(
                                "D1",
                                "T1",
                                "",
                                mode.equals("changed-token") ? "new" : null,
                                replay.toArray(new String[0])));
            }
            String name = "reader-" + mode;
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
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

    private static String encode(String text) {
        return URLEncoder.encode(text, StandardCharsets.UTF_8);
    }

    private static String entity(String id, String extra) {
        return "{\"id\":\"" + id + "\"" + extra + "}";
    }

    private static String document(String id, String extra) {
        return entity(id, ",\"type\":\"doc\",\"name\":\"Document " + id + "\"" + extra);
    }

    private static String nativeRow(String id, String extra) {
        return entity(
                id,
                ",\"type\":\"row\",\"values\":{\"c-column-one\":9223372036854775808,\"c-column-two\":1234567890.12345678900,\"c-array\":[false,null,[1,2]],\"c-rich\":{\"@type\":\"Person\",\"email\":null}}"
                        + extra);
    }

    private static String line(String id, String text) {
        return "{"
                + (id == null ? "" : "\"id\":" + JSON.getNodeFactory().textNode(id) + ",")
                + "\"type\":\"line\",\"itemContent\":{\"style\":\"paragraph\",\"format\":\"plainText\",\"content\":"
                + JSON.getNodeFactory().textNode(text)
                + ",\"lineLevel\":0}}";
    }

    private static ObjectNode get(
            String path, String query, String token, String link, String... items) {
        return JSON.createObjectNode()
                .put("path", BASE + path)
                .put("query", query)
                .put(
                        "response",
                        "{"
                                + (token == null
                                        ? ""
                                        : "\"nextPageToken\":"
                                                + JSON.getNodeFactory().textNode(token)
                                                + ",")
                                + (link == null
                                        ? ""
                                        : "\"nextPageLink\":"
                                                + JSON.getNodeFactory().textNode(link)
                                                + ",")
                                + "\"items\":["
                                + String.join(",", items)
                                + "]}");
    }

    private static ObjectNode docs(String... items) {
        return get("/docs", "", null, null, items);
    }

    private static ObjectNode child(String doc, String resource, String... items) {
        return get(
                "/docs/"
                        + doc
                        + "/"
                        + (resource.equals("permissions") ? "acl/permissions" : resource),
                "",
                null,
                null,
                items);
    }

    private static ObjectNode rows(
            String doc, String table, String query, String token, String... items) {
        return get("/docs/" + doc + "/tables/" + table + "/rows", query, token, null, items);
    }

    private static ObjectNode content(
            String doc, String page, String query, String token, String... items) {
        return get("/docs/" + doc + "/pages/" + page + "/content", query, token, null, items);
    }

    private static JsonNode expected(
            String id, String doc, String table, String page, String payload) throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("entity_id", id)
                        .put("doc_id", doc)
                        .put("table_id", table)
                        .put("page_id", page);
        row.set("data", JSON.readTree(payload));
        return row;
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 5, line);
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
        assertFalse(output.contains(CodaPeer.TOKEN), "data API key leaked");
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
                                CodaPeer.PASSWORD,
                                "-keypass",
                                CodaPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CodaPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/coda-peer/" + name + ".pem";
    }

    /**
     * Synthetic job settings with explicit paging and transport limits.
     *
     * <p>Each invocation passes a fresh argument array to the real engine container.
     */
    private static final class Settings {
        final String name;
        final String resource;
        String trust = CodaIT.trust;
        String token = CodaPeer.TOKEN;
        int request = 60000;
        int operation = 70000;
        int attempts = 1;
        int bytes = 8388608;
        int pages = 10000;
        Integer pageSize;
        String config = "/coda.conf";
        String format = "rich";

        Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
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
                                    "api.format=" + format));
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
        private static final String PEER = "/tmp/coda-peer";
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
            container.withExtraHost(CodaPeer.HOST, "127.0.0.1");
            container.withExtraHost("coda-trap.invalid", "127.0.0.1");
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
                stage(container, CodaPeer.class);
                stage(container, CodaRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Coda fixture", failure);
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
                    CodaPeer.class.getName(),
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
                    CodaRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/coda-" + name;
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
