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
package org.apache.seatunnel.e2e.connector.concord;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.concord.ConcordRecoveryProbe;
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
 * Verifies native Concord API reads through Java 11 Zeta.
 *
 * <p>Independent literal HTTPS fixtures validate each route, API key placement, scope and
 * continuation before committed full rows are compared as a multiset. No production resource table
 * is used to build fixtures.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ConcordIT extends TestSuiteBase {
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
        trust = identity("trusted", ConcordPeer.HOST, ",dns:" + ConcordPeer.SANDBOX);
        wrongTrust = identity("untrusted", ConcordPeer.HOST, ",dns:" + ConcordPeer.SANDBOX);
        wrongNameTrust = identity("wrong-name", "unrelated.invalid", "");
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

    private static final String PREFIX = "/api/rest/1";
    private static final String ORG = "12";
    private static final String OTHER = "9223372036854775807";
    private static final String OLD_UUID = "AB12cd";
    private static final String NEW_UUID = "0123456789abcdefghIJKL";
    private static final String[] ALL = {
        "user_organizations",
        "agreements",
        "organization",
        "folders",
        "reports",
        "tags",
        "organization_members"
    };

    @Test
    void readsAllSevenResourcesAndKeepsOrganizationProvenanceAndNativeValues() throws Exception {
        Settings settings = new Settings("all-native", ALL);
        settings.pageSize = 2;
        String a = org(ORG), b = org(OTHER);
        String shared = agreement(OLD_UUID, OTHER, false, "DRAFT");
        String current = agreement(NEW_UUID, ORG, true, "CURRENT_CONTRACT");
        String tree = folder(0, "根 🌏", folder(1, "合同", folder(2, "Archived")));
        String report = reportRow("SIGNED_IN_THE_LAST_30_DAYS");
        String firstTag = tag(5, ORG), secondTag = tag(5, OTHER);
        String member1 = member(19, ORG, true), member2 = member(19, OTHER, true);
        List<ObjectNode> script =
                List.of(
                        organizations(b, a),
                        agreements(ORG, 0, 2, 2, 2, 1, false, "", shared, current),
                        get(orgPath(ORG), a),
                        get(orgPath(ORG) + "/folders", tree),
                        reports(ORG, 0, 2, 1, report),
                        tags(ORG, firstTag),
                        members(ORG, 0, 2, 2, 1, false, false, member1),
                        agreements(OTHER, 0, 2, 2, 1, 0, false, "", shared),
                        get(orgPath(OTHER), b),
                        get(orgPath(OTHER) + "/folders", tree),
                        reports(OTHER, 0, 2, 1, report),
                        tags(OTHER, secondTag),
                        members(OTHER, 0, 2, 2, 1, false, false, member2));
        program(settings.name, script);
        success(run(settings));
        consumed(settings.name, script.size());
        assertRows(
                settings.name,
                List.of(
                        expected("user_organizations", ORG, ORG, "api", a),
                        expected("user_organizations", OTHER, OTHER, "api", b),
                        expected("agreements", OLD_UUID, ORG, "api", shared),
                        expected("agreements", NEW_UUID, ORG, "api", current),
                        expected("organization", ORG, ORG, "api", a),
                        expected("folders", "0", ORG, "api", tree),
                        expected("reports", "SIGNED_IN_THE_LAST_30_DAYS", ORG, "api", report),
                        expected("tags", "5", ORG, "api", firstTag),
                        expected("organization_members", "19", ORG, "api", member1),
                        expected("agreements", OLD_UUID, OTHER, "api", shared),
                        expected("organization", OTHER, OTHER, "api", b),
                        expected("folders", "0", OTHER, "api", tree),
                        expected("reports", "SIGNED_IN_THE_LAST_30_DAYS", OTHER, "api", report),
                        expected("tags", "5", OTHER, "api", secondTag),
                        expected("organization_members", "19", OTHER, "api", member2)));
    }

    @Test
    void usesTheNativeAgreementPageEchoAndProviderEffectiveLimit() throws Exception {
        Settings settings = new Settings("agreement-provider-cap", "agreements");
        settings.pageSize = 4;
        String old = agreement(OLD_UUID, ORG, true, "DRAFT");
        String now = agreement(NEW_UUID, ORG, true, "TEMPLATE");
        program(
                settings.name,
                List.of(
                        organizations(org(ORG)),
                        agreements(ORG, 0, 4, 1, 2, 0, false, "", old),
                        agreements(ORG, 1, 1, 1, 2, 0, false, "", now)));
        success(run(settings));
        consumed(settings.name, 3);
        assertRows(
                settings.name,
                List.of(
                        expected("agreements", OLD_UUID, ORG, "api", old),
                        expected("agreements", NEW_UUID, ORG, "api", now)));
    }

    @Test
    void sendsRepeatedExplicitStagesAndHonorsTheInboxSelection() throws Exception {
        Settings settings = new Settings("agreement-stages", "agreements");
        settings.statuses = List.of("NEGO_INVITE", "DRAFT");
        settings.archived = false;
        String invitation = agreement(NEW_UUID, OTHER, true, "NEGO_INVITE");
        program(
                settings.name,
                List.of(
                        organizations(org(ORG)),
                        agreements(
                                ORG,
                                0,
                                25,
                                25,
                                1,
                                1,
                                true,
                                "&statuses=DRAFT&statuses=NEGO_INVITE",
                                invitation)));
        success(run(settings));
        consumed(settings.name, 2);
        assertRows(
                settings.name, List.of(expected("agreements", NEW_UUID, ORG, "api", invitation)));
        Settings denied = new Settings("agreement-out-of-inbox", "agreements");
        denied.archived = false;
        fails(
                denied,
                List.of(
                        organizations(org(ORG)),
                        agreements(
                                ORG,
                                0,
                                25,
                                25,
                                1,
                                0,
                                true,
                                "",
                                agreement(OLD_UUID, ORG, false, "DRAFT"))),
                "outside the selected inbox scope");
    }

    @Test
    void readsReportPagesFromZeroAndPreservesTheEmptyTerminalContract() throws Exception {
        Settings settings = new Settings("report-page-number", "reports");
        settings.pageSize = 1;
        String one = reportRow("run-1"), two = reportRow("run-2");
        program(
                settings.name,
                List.of(
                        organizations(org(ORG), org(OTHER)),
                        reports(ORG, 0, 1, 2, one),
                        reports(ORG, 1, 1, 2, two),
                        reports(OTHER, 0, 1, 0)));
        success(run(settings));
        consumed(settings.name, 4);
        assertRows(
                settings.name,
                List.of(
                        expected("reports", "run-1", ORG, "api", one),
                        expected("reports", "run-2", ORG, "api", two)));
    }

    @Test
    void advancesMemberOffsetsAcrossShortPagesAndPreservesTheOptionalTypes() throws Exception {
        Settings settings = new Settings("member-offset-short", "organization_members");
        settings.pageSize = 4;
        settings.inactive = true;
        settings.invitations = true;
        String active = member(17, ORG, true), inactive = member(18, ORG, false);
        String invitation =
                object(
                        "\"type\":\"INVITATION\",\"invitation\":{\"id\":17,\"email\":\"invite@example.invalid\"}");
        String legacy = object("\"user\":{\"id\":19},\"organization\":{\"id\":12}");
        program(
                settings.name,
                List.of(
                        organizations(org(ORG)),
                        members(ORG, 0, 4, 2, 4, true, true, active),
                        members(ORG, 1, 2, 2, 4, true, true, inactive, invitation),
                        members(ORG, 3, 2, 2, 4, true, true, legacy)));
        success(run(settings));
        consumed(settings.name, 4);
        assertRows(
                settings.name,
                List.of(
                        expected("organization_members", "17", ORG, "api", active),
                        expected("organization_members", "18", ORG, "api", inactive),
                        expected("organization_members", "invitation:17", ORG, "api", invitation),
                        expected("organization_members", "user:19", ORG, "api", legacy)));
    }

    @Test
    void scopesOrganizationDiscoveryAndSkipsUnselectedChildren() throws Exception {
        Settings settings = new Settings("exact-organization", "user_organizations", "tags");
        settings.organizations = List.of(OTHER);
        String organization = org(OTHER);
        String one = tag(8, OTHER);
        program(settings.name, List.of(organizations(org(ORG), organization), tags(OTHER, one)));
        success(run(settings));
        consumed(settings.name, 2);
        assertRows(
                settings.name,
                List.of(
                        expected("user_organizations", OTHER, OTHER, "api", organization),
                        expected("tags", "8", OTHER, "api", one)));
    }

    @Test
    void returnsNoRowsOrChildCallsForAnEmptyOrganizationWorklist() throws Exception {
        Settings settings = new Settings("no-organizations", ALL);
        program(settings.name, List.of(organizations()));
        success(run(settings));
        consumed(settings.name, 1);
        assertRows(settings.name, List.of());
    }

    @Test
    void rejectsUnknownDuplicateAndOutOfRangeDiscoveryIds() throws Exception {
        Settings missing = new Settings("not-visible", "tags");
        missing.organizations = List.of(OTHER);
        fails(missing, List.of(organizations(org(ORG))), "not visible to this API key");
        fails(
                new Settings("duplicate-organization", "tags"),
                List.of(organizations(org(ORG), org(ORG))),
                "organization ID repeated");
        fails(
                new Settings("overflow-organization", "tags"),
                List.of(organizations("{\"id\":9223372036854775808}")),
                "invalid organization ID");
    }

    @Test
    void rejectsPaginationContradictionsBeforeAdvancing() throws Exception {
        Settings agreementCount = new Settings("agreement-count-drift", "agreements");
        agreementCount.pageSize = 1;
        fails(
                agreementCount,
                List.of(
                        organizations(org(ORG)),
                        agreements(
                                ORG,
                                0,
                                1,
                                1,
                                2,
                                0,
                                false,
                                "",
                                agreement(OLD_UUID, ORG, true, "DRAFT")),
                        agreements(
                                ORG,
                                1,
                                1,
                                1,
                                3,
                                0,
                                false,
                                "",
                                agreement(NEW_UUID, ORG, true, "DRAFT"))),
                "inconsistent total or pagination metadata");
        Settings agreementEcho = new Settings("agreement-echo", "agreements");
        ObjectNode malformed =
                agreements(
                        ORG, 0, 25, 25, 1, 0, false, "", agreement(OLD_UUID, ORG, true, "DRAFT"));
        malformed.put(
                "response",
                malformed
                        .path("response")
                        .asText()
                        .replace("\"numberOfItems\":1", "\"numberOfItems\":2"));
        fails(
                agreementEcho,
                List.of(organizations(org(ORG)), malformed),
                "native agreement page metadata");
        Settings agreementOrdinal = new Settings("agreement-ordinal", "agreements");
        ObjectNode wrongNumber =
                agreements(
                        ORG, 0, 25, 25, 1, 0, false, "", agreement(OLD_UUID, ORG, true, "DRAFT"));
        wrongNumber.put(
                "response",
                wrongNumber.path("response").asText().replace("\"page\":0", "\"page\":1"));
        fails(
                agreementOrdinal,
                List.of(organizations(org(ORG)), wrongNumber),
                "native agreement page metadata");
        Settings memberEcho = new Settings("member-offset-echo", "organization_members");
        ObjectNode off = members(ORG, 0, 25, 25, 1, false, false, member(1, ORG, true));
        off.put("response", off.path("response").asText().replace("\"start\":0", "\"start\":1"));
        fails(memberEcho, List.of(organizations(org(ORG)), off), "native member offset");
    }

    @Test
    void failsAShortNumberedPageWithOutstandingRowsAndAnEmptyMidMemberPage() throws Exception {
        Settings report = new Settings("short-report", "reports");
        report.pageSize = 2;
        fails(
                report,
                List.of(organizations(org(ORG)), reports(ORG, 0, 2, 3, reportRow("only"))),
                "short numbered page before the reported total");
        assertRows(report.name, List.of());
        Settings members = new Settings("empty-member-page", "organization_members");
        fails(
                members,
                List.of(organizations(org(ORG)), members(ORG, 0, 25, 25, 1, false, false)),
                "inconsistent total or pagination metadata");
    }

    @Test
    void rejectsARepeatedIdentityWithinAnOrganizationButAllowsReuseAcrossOrganizations()
            throws Exception {
        Settings settings = new Settings("duplicate-agreement", "agreements");
        settings.pageSize = 1;
        String a = agreement(OLD_UUID, ORG, true, "DRAFT");
        fails(
                settings,
                List.of(
                        organizations(org(ORG)),
                        agreements(ORG, 0, 1, 1, 2, 0, false, "", a),
                        agreements(ORG, 1, 1, 1, 2, 0, false, "", a)),
                "record identity repeated");
    }

    @Test
    void rejectsOrganizationMemberAndTagRowsFromAnotherScope() throws Exception {
        fails(
                new Settings("wrong-org-detail", "organization"),
                List.of(organizations(org(ORG)), get(orgPath(ORG), org(OTHER))),
                "organization detail did not match");
        fails(
                new Settings("wrong-tag-org", "tags"),
                List.of(organizations(org(ORG)), tags(ORG, tag(1, OTHER))),
                "tag did not belong");
        fails(
                new Settings("wrong-member-org", "organization_members"),
                List.of(
                        organizations(org(ORG)),
                        members(ORG, 0, 25, 25, 1, false, false, member(1, OTHER, true))),
                "member did not belong");
    }

    @Test
    void retainsEmptyFolderRootsAndRejectsInvalidOrRepeatedTreeNodes() throws Exception {
        Settings empty = new Settings("empty-folder-root", "folders");
        String root = folder(0, "");
        program(empty.name, List.of(organizations(org(ORG)), get(orgPath(ORG) + "/folders", root)));
        success(run(empty));
        consumed(empty.name, 2);
        assertRows(empty.name, List.of(expected("folders", "0", ORG, "api", root)));
        fails(
                new Settings("duplicate-tree-id", "folders"),
                List.of(
                        organizations(org(ORG)),
                        get(orgPath(ORG) + "/folders", folder(0, "root", folder(0, "descendant")))),
                "invalid, repeated or oversized folder tree");
        fails(
                new Settings("bad-tree-children", "folders"),
                List.of(
                        organizations(org(ORG)),
                        get(
                                orgPath(ORG) + "/folders",
                                "{\"id\":0,\"name\":\"folder\",\"children\":{}}")),
                "invalid or oversized children");
    }

    @Test
    void separatesSandboxAndProductionCredentialNamespaces() throws Exception {
        Settings sandbox = new Settings("sandbox-host", "tags");
        sandbox.env = "uat";
        String data = tag(8, ORG);
        program(
                sandbox.name,
                List.of(
                        organizations(org(ORG)).put("environment", "uat"),
                        tags(ORG, data).put("environment", "uat")));
        success(run(sandbox));
        consumed(sandbox.name, 2);
        assertRows(sandbox.name, List.of(expected("tags", "8", ORG, "uat", data)));
        Settings denial = new Settings("sandbox-no-fallback", "tags");
        denial.env = "uat";
        denial.attempts = 3;
        fails(
                denial,
                List.of(organizations().put("environment", "uat").put("status", 401)),
                "HTTP 401");
    }

    @Test
    void handlesRetryAfterAndBoundedServerErrorsOnTheSameRequest() throws Exception {
        Settings settings = new Settings("retry-then-ok", "user_organizations");
        settings.attempts = 4;
        String a = org(ORG);
        program(
                settings.name,
                List.of(
                        organizations().put("status", 429).put("Retry-After", "2"),
                        organizations().put("status", 503).put("Retry-After", "0"),
                        organizations(a)));
        success(run(settings));
        consumed(settings.name, 3);
        List<String> timestamps = engine.lines(settings.name + ".times");
        assertTrue(
                Long.parseLong(timestamps.get(1)) - Long.parseLong(timestamps.get(0)) >= 2000L,
                timestamps.toString());
        assertRows(settings.name, List.of(expected("user_organizations", ORG, ORG, "api", a)));
        Settings exhausted = new Settings("failed-500", "tags");
        exhausted.attempts = 2;
        fails(
                exhausted,
                List.of(
                        organizations(a),
                        tags(ORG).put("status", 500),
                        tags(ORG).put("status", 500)),
                "HTTP 500 retry budget exhausted");
    }

    @Test
    void rejectsDeniedOrMissingResourcesAndSanitizesRemoteErrors() throws Exception {
        for (int status : List.of(401, 403, 404)) {
            Settings settings = new Settings("explicit-error-" + status, "organization");
            settings.attempts = 3;
            fails(
                    settings,
                    List.of(
                            organizations(org(ORG)),
                            get(
                                            orgPath(ORG),
                                            "{\"error\":\"private-provider-message "
                                                    + ConcordPeer.TOKEN
                                                    + "\"}")
                                    .put("status", status)),
                    "HTTP " + status);
        }
        Settings body = new Settings("error-envelope", "user_organizations");
        fails(
                body,
                List.of(
                        get(
                                PREFIX + "/user/me/organizations",
                                "{\"error\":\"private-provider-message\"}")),
                "unsuccessful JSON response");
    }

    @Test
    void rejectsBackoffBeyondTheDeadlineAndBoundsProviderResponses() throws Exception {
        Settings deadline = new Settings("excessive-retry-after", "tags");
        deadline.attempts = 3;
        fails(
                deadline,
                List.of(organizations().put("status", 429).put("Retry-After", "600")),
                "retry delay exceeds request deadline");
        Settings budget = new Settings("too-many-pages", "tags");
        budget.requests = 1;
        fails(budget, List.of(organizations(org(ORG))), "max_requests exhausted");
    }

    @Test
    void preservesTlsHostnameChecksAndStopsCrossOriginRedirects() throws Exception {
        Settings ca = new Settings("wrong-ca", "user_organizations");
        ca.certificate = wrongTrust;
        fails(ca, List.of(), "TLS certificate");
        selectIdentity("wrong-name");
        Settings san = new Settings("wrong-hostname", "user_organizations");
        san.env = "uat";
        san.certificate = wrongNameTrust;
        fails(san, List.of(), "TLS certificate");
        selectIdentity("trusted");
        fails(
                new Settings("redirect", "user_organizations"),
                List.of(organizations().put("status", 307).put("mode", "redirect")),
                "HTTP 307");
    }

    @Test
    void acceptsNegotiatedGzipAndRejectsDecodedOversizeAndInvalidEncoding() throws Exception {
        Settings gzip = new Settings("gzip-valid", "user_organizations");
        String a = org(ORG);
        program(gzip.name, List.of(organizations(a).put("mode", "gzip")));
        success(run(gzip));
        consumed(gzip.name, 1);
        assertRows(gzip.name, List.of(expected("user_organizations", ORG, ORG, "api", a)));
        Settings cap = new Settings("gzip-oversize", "user_organizations");
        cap.bytes = 1024;
        fails(
                cap,
                List.of(
                        organizations("{\"id\":12,\"name\":" + quote("x".repeat(2048)) + "}")
                                .put("mode", "gzip")),
                "max_response_bytes");
        fails(
                new Settings("br-encoding", "user_organizations"),
                List.of(organizations().put("encoding", "br")),
                "unsupported response compression");
    }

    @Test
    void rejectsMalformedContentAndLegacyAgreementEnvelopeOrIdentity() throws Exception {
        fails(
                new Settings("wrong-mime", "user_organizations"),
                List.of(organizations().put("mime", "text/plain")),
                "Content-Type");
        fails(
                new Settings("invalid-utf8", "user_organizations"),
                List.of(
                        organizations()
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "invalid UTF-8");
        fails(
                new Settings("duplicate-json", "user_organizations"),
                List.of(
                        organizations()
                                .put("response", "{\"organizations\":[],\"organizations\":[]}")),
                "invalid UTF-8 JSON");
        fails(
                new Settings("trailing-json", "user_organizations"),
                List.of(organizations().put("response", "{\"organizations\":[]} null")),
                "invalid UTF-8 JSON");
        Settings legacy = new Settings("legacy-uid", "agreements");
        ObjectNode oldBody =
                agreements(
                        ORG, 0, 25, 25, 1, 0, false, "", agreement(OLD_UUID, ORG, true, "DRAFT"));
        oldBody.put("response", oldBody.path("response").asText().replace("\"uuid\"", "\"uid\""));
        fails(legacy, List.of(organizations(org(ORG)), oldBody), "invalid agreement UUID");
    }

    @Test
    void validatesEnvironmentStagesAndInt64OrganizationSelectionBeforeNetwork() throws Exception {
        Settings environment = new Settings("bad-environment", "tags");
        environment.env = "other.invalid";
        fails(environment, List.of(), "expected api or uat");
        Settings org = new Settings("invalid-native-org", "tags");
        org.organizations = List.of("0123456789abcdefghIJKL");
        fails(org, List.of(), "positive Int64 organization IDs");
        Settings badStage = new Settings("bad-stage", "agreements");
        badStage.statuses = List.of("unknown");
        fails(badStage, List.of(), "distinct Concord agreement stages");
    }

    @Test
    void enforcesResponseDeadlineDuringTrickleAndClosesTheSocket() throws Exception {
        Settings settings = new Settings("deadline-trickle", "tags");
        settings.timeout = 2500;
        settings.attempts = 2;
        fails(
                settings,
                List.of(organizations(org(ORG)), tags(ORG, tag(5, ORG)).put("mode", "trickle")),
                "deadline");
        Awaitility.await()
                .atMost(8, TimeUnit.SECONDS)
                .until(() -> engine.exists(settings.name + ".disconnect"));
        assertRows(settings.name, List.of());
    }

    @Test
    void cancelsTheInFlightChildReadWithoutPublishingAPartialObject() throws Exception {
        Settings settings = new Settings("cancel-tag", "tags");
        program(
                settings.name,
                List.of(organizations(org(ORG)), tags(ORG, tag(5, ORG)).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(settings.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(8, TimeUnit.SECONDS)
                    .until(() -> engine.exists(settings.name + ".disconnect"));
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(settings.name, 2);
        assertRows(settings.name, List.of());
    }

    @Test
    void restoresUnfinishedOrganizationDiscoveryAndThenReadsItsChildren() throws Exception {
        Settings settings = new Settings("unfinished-parent", "user_organizations", "tags");
        String a = org(ORG), t = tag(9, ORG);
        String id = saveBlocked(settings, List.of(organizations(a).put("mode", "partial")));
        String restored = "restored-parent";
        program(restored, List.of(organizations(a), tags(ORG, t)));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(restored, 2);
        assertRows(
                settings.name,
                List.of(
                        expected("user_organizations", ORG, ORG, "api", a),
                        expected("tags", "9", ORG, "api", t)));
    }

    @Test
    void restoresTheNextAgreementPageAfterRevalidatingTheOrganizationWorklist() throws Exception {
        Settings settings = new Settings("agreement-page-savepoint", "agreements");
        settings.pageSize = 1;
        String a = agreement(OLD_UUID, OTHER, true, "DRAFT"),
                b = agreement(NEW_UUID, ORG, true, "DRAFT");
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                organizations(org(OTHER), org(ORG)),
                                agreements(ORG, 0, 1, 1, 2, 0, false, "", a),
                                agreements(ORG, 1, 1, 1, 2, 0, false, "", b)
                                        .put("mode", "partial")));
        String restored = "restored-agreement";
        program(
                restored,
                List.of(
                        organizations(org(ORG), org(OTHER)),
                        agreements(ORG, 1, 1, 1, 2, 0, false, "", b),
                        agreements(OTHER, 0, 1, 1, 0, 0, false, "")));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(restored, 3);
        assertRows(
                settings.name,
                List.of(
                        expected("agreements", OLD_UUID, ORG, "api", a),
                        expected("agreements", NEW_UUID, ORG, "api", b)));
    }

    @Test
    void restoresAfterSwitchingOrganizationsWithoutRepeatingTheCompletedChild() throws Exception {
        Settings settings = new Settings("organization-switch", "tags");
        String a = tag(5, ORG), b = tag(5, OTHER);
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                organizations(org(ORG), org(OTHER)),
                                tags(ORG, a),
                                tags(OTHER, b).put("mode", "partial")));
        String restored = "restored-organization-switch";
        program(restored, List.of(organizations(org(OTHER), org(ORG)), tags(OTHER, b)));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(restored, 2);
        assertRows(
                settings.name,
                List.of(
                        expected("tags", "5", ORG, "api", a),
                        expected("tags", "5", OTHER, "api", b)));
    }

    @Test
    void rejectsAChangedOrganizationWorklistBeforeReadingTheSavedChild() throws Exception {
        Settings settings = new Settings("organization-drift", "user_organizations", "tags");
        String a = org(ORG);
        String id =
                saveBlocked(
                        settings,
                        List.of(organizations(a), tags(ORG, tag(4, ORG)).put("mode", "partial")));
        String restored = "restored-organization-drift";
        program(restored, List.of(organizations(a, org(OTHER))));
        failed(
                engine.restoreJob(settings.config, id, settings.variables()),
                "organization worklist changed");
        consumed(restored, 1);
        assertRows(settings.name, List.of(expected("user_organizations", ORG, ORG, "api", a)));
    }

    @Test
    void restoresTerminalStateWithoutDiscoveryOrDuplicateRows() throws Exception {
        Settings settings = new Settings("terminal-savepoint", "tags");
        settings.config = "/concord-terminal.conf";
        String t = tag(5, ORG);
        List<JsonNode> wanted = List.of(expected("tags", "5", ORG, "api", t));
        program(settings.name, List.of(organizations(org(ORG)), tags(ORG, t)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(settings.name, wanted));
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(settings.name, 2);
        String restored = "terminal-restored";
        program(restored, List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed(restored, 0);
            assertRows(settings.name, wanted);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesPackagedReaderSuffixAndRejectsBothRecordAndParentDrift() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int id = 1; id <= 33; id++) {
            rows.add(tag(id, ORG));
        }
        for (String mode : List.of("resume", "reordered", "changed-page", "changed-parent")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-page")) {
                replay.set(0, replay.get(0).replace("\"nullable\":null", "\"nullable\":42"));
            } else if (mode.equals("reordered")) {
                ObjectNode reordered = (ObjectNode) JSON.readTree(replay.get(0));
                JsonNode id = reordered.remove("id");
                reordered.set("id", id);
                replay.set(0, reordered.toString());
            }
            String name = "reader-" + mode;
            List<ObjectNode> scripted =
                    new ArrayList<>(
                            List.of(
                                    organizations(org(ORG)),
                                    tags(ORG, rows.toArray(new String[0]))));
            if (mode.equals("changed-parent")) {
                scripted.add(organizations(org(ORG), org(OTHER)));
            } else {
                scripted.add(organizations(org(ORG)));
                scripted.add(tags(ORG, replay.toArray(new String[0])));
            }
            program(name, scripted);
            success(engine.probe(mode));
            consumed(name, scripted.size());
        }
        program("reader-zero", List.of());
        success(engine.probe("zero"));
        consumed("reader-zero", 0);
    }

    private String saveBlocked(Settings settings, List<ObjectNode> steps) throws Exception {
        program(settings.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(settings.name + ".started"));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            engine.touch(settings.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(settings.name, steps.size());
        return id;
    }

    private static String quote(String value) {
        return JSON.getNodeFactory().textNode(value).toString();
    }

    private static String array(String... rows) {
        return "[" + String.join(",", rows) + "]";
    }

    private static String object(String fields) {
        return "{" + fields + EXTRA + "}";
    }

    private static String org(String id) {
        return object(
                "\"id\":"
                        + id
                        + ",\"name\":\"Workspace 🌏\",\"newOrganizationId\":\"0123456789abcdefghIJKL\"");
    }

    private static String agreement(String uuid, String owner, boolean inboxed, String status) {
        return object(
                "\"uuid\":"
                        + quote(uuid)
                        + ",\"organizationId\":"
                        + owner
                        + ",\"isInboxed\":"
                        + inboxed
                        + ",\"status\":"
                        + quote(status));
    }

    private static String reportRow(String id) {
        return object("\"id\":" + quote(id) + ",\"filters\":[{\"foo\":null}]");
    }

    private static String folder(long id, String name, String... children) {
        return object(
                "\"id\":" + id + ",\"name\":" + quote(name) + ",\"children\":" + array(children));
    }

    private static String tag(long id, String org) {
        return object("\"id\":" + id + ",\"organizationId\":" + org + ",\"name\":\"标签\"");
    }

    private static String member(long membership, String org, boolean active) {
        return object(
                "\"type\":\"USER\",\"userOrganizationId\":"
                        + membership
                        + ",\"user\":{\"id\":123},\"isActive\":"
                        + active
                        + ",\"organization\":{\"id\":"
                        + org
                        + "}");
    }

    private static ObjectNode organizations(String... rows) {
        return get(PREFIX + "/user/me/organizations", "{\"organizations\":" + array(rows) + "}");
    }

    private static String orgPath(String id) {
        return PREFIX + "/organizations/" + id;
    }

    private static ObjectNode agreements(
            String org,
            int page,
            int requestSize,
            int effective,
            long total,
            long invitations,
            boolean inboxed,
            String statuses,
            String... rows) {
        return get(
                        PREFIX + "/user/me/organizations/" + org + "/agreements",
                        "{\"items\":"
                                + array(rows)
                                + ",\"page\":"
                                + page
                                + ",\"numberOfItemsByPage\":"
                                + effective
                                + ",\"numberOfItems\":"
                                + rows.length
                                + ",\"total\":"
                                + total
                                + ",\"totalInvitations\":"
                                + invitations
                                + ",\"result\":\"success\"}")
                .put(
                        "query",
                        "page="
                                + page
                                + "&numberOfItemsByPage="
                                + requestSize
                                + "&isInboxed="
                                + inboxed
                                + statuses);
    }

    private static ObjectNode reports(String org, int page, int size, long total, String... rows) {
        return get(
                        orgPath(org) + "/reports",
                        "{\"reports\":"
                                + array(rows)
                                + ",\"totalCount\":"
                                + total
                                + ",\"sampleReports\":[\"SAMPLE\"]}")
                .put("query", "page=" + page + "&numberOfItemsByPage=" + size);
    }

    private static ObjectNode tags(String org, String... rows) {
        return get(PREFIX + "/tags", "{\"tags\":" + array(rows) + "}")
                .put("query", "organizationId=" + org);
    }

    private static ObjectNode members(
            String org,
            int start,
            int requested,
            int effective,
            long total,
            boolean inactive,
            boolean invitations,
            String... rows) {
        return get(
                        orgPath(org) + "/members",
                        "{\"members\":"
                                + array(rows)
                                + ",\"start\":"
                                + start
                                + ",\"limit\":"
                                + effective
                                + ",\"totalCount\":"
                                + total
                                + "}")
                .put(
                        "query",
                        "start="
                                + start
                                + "&limit="
                                + requested
                                + "&corporation=false"
                                + "&includeInactive="
                                + inactive
                                + "&invitations="
                                + invitations);
    }

    private static ObjectNode get(String path, String response) {
        return JSON.createObjectNode().put("path", path).put("query", "").put("response", response);
    }

    private static JsonNode expected(
            String resource, String id, String organization, String environment, String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("record_id", id)
                        .put("organization_id", organization)
                        .put("environment", environment);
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
        failed(run(settings), reason);
        consumed(settings.name, steps.size());
    }

    private static void failed(Container.ExecResult result, String reason) {
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(
                output.contains(ConcordPeer.TOKEN) || output.contains(ConcordPeer.SANDBOX_TOKEN),
                "API key leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
    }

    private static String jobId() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static String identity(String name, String hostname, String additionalSan)
            throws Exception {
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
                                "SAN=dns:" + hostname + additionalSan,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                ConcordPeer.PASSWORD,
                                "-keypass",
                                ConcordPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, ConcordPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/concord-peer/" + name + ".pem";
    }

    /**
     * Configures one job's environment, authorization and scoped read budgets.
     *
     * <p>Production and sandbox names resolve to the owned TLS peer only in the test container.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String certificate = trust;
        String env = "api";
        String config = "/concord.conf";
        List<String> organizations = List.of();
        List<String> statuses = List.of();
        boolean archived = true;
        boolean inactive;
        boolean invitations;
        int pageSize = 25;
        int requests = 10000;
        int attempts = 1;
        int timeout = 60000;
        int bytes = 8388608;
        int interval;

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.resources=" + JSON.valueToTree(resources),
                "api.organizations=" + JSON.valueToTree(organizations),
                "api.statuses=" + JSON.valueToTree(statuses),
                "api.env=" + env,
                "api.token=" + ("uat".equals(env) ? ConcordPeer.SANDBOX_TOKEN : ConcordPeer.TOKEN),
                "api.certificate=" + certificate,
                "api.page_size=" + pageSize,
                "api.archived=" + archived,
                "api.inactive=" + inactive,
                "api.invitations=" + invitations,
                "api.requests=" + requests,
                "api.attempts=" + attempts,
                "api.timeout=" + timeout,
                "api.interval=" + interval,
                "api.bytes=" + bytes
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/concord-peer";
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
            container.withExtraHost(ConcordPeer.HOST, "127.0.0.1");
            container.withExtraHost(ConcordPeer.SANDBOX, "127.0.0.1");
            container.withExtraHost("concord-trap.invalid", "127.0.0.1");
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
                stage(container, ConcordPeer.class);
                stage(container, ConcordRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Concord fixture", failure);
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
                    ConcordPeer.class.getName(),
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
                    ConcordRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/concord-" + name;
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
