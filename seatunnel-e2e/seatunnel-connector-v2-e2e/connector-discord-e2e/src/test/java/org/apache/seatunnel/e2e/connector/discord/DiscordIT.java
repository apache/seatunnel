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
package org.apache.seatunnel.e2e.connector.discord;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.discord.DiscordRecoveryProbe;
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
 * Verifies Discord v10 guild resources through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures validate each native request, response envelope, time window and session
 * parent alongside a transactional sink.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DiscordIT extends TestSuiteBase {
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
        trust = identity("trusted", DiscordPeer.HOST);
        wrongTrust = identity("untrusted", DiscordPeer.HOST);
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

    private static final String GUILD = "18446744073709551615";
    private static final String ROOT = "/users/@me/guilds?limit=200&after=0";
    private static final String CHANNELS = "/guilds/" + GUILD + "/channels";
    private static final String ACTIVE = "/guilds/" + GUILD + "/threads/active";
    private static final String PUBLIC = "/channels/100/threads/archived/public?limit=100";
    private static final String PRIVATE = "/channels/100/threads/archived/private?limit=100";
    private static final String BOUNDARY = "2025-01-02T00:00:00.123456Z";
    private static final String OVERLAP = "&before=2025-01-02T00%3A00%3A00.123457Z";
    private static final String OLDER = "2025-01-01T23:59:00Z";

    @Test
    void readsAllSevenResourcesWithExactIdsAndNativeFields() throws Exception {
        String guild = guild(GUILD);
        String channel = channel("100", 0);
        String message = message("800", "100", "hello Ω");
        String member = member("18446744073709551614");
        String role =
                "{\"id\":\"201\",\"name\":\"role\",\"permissions\":\"9007199254740999\",\"tags\":{},"
                        + "\"position\":0,\"color\":0,\"colors\":{\"primary_color\":0,\"secondary_color\":null,"
                        + "\"tertiary_color\":null},\"hoist\":false,\"managed\":false,\"mentionable\":false,"
                        + "\"icon\":null,\"unicode_emoji\":null,\"flags\":0}";
        String thread = thread("400", "100", 11, null);
        String event =
                "{\"id\":\"500\",\"guild_id\":\""
                        + GUILD
                        + "\",\"channel_id\":null,\"name\":\"event\",\"description\":null,"
                        + "\"scheduled_start_time\":\"2025-01-01T00:00:00Z\","
                        + "\"scheduled_end_time\":\"2025-01-01T01:00:00Z\",\"entity_type\":3,\"status\":1,"
                        + "\"creator_id\":null,\"image\":null,\"entity_id\":null,\"recurrence_rule\":null,"
                        + "\"privacy_level\":2,\"guild_scheduled_event_exceptions\":[],"
                        + "\"entity_metadata\":{\"location\":\"office\"}}";
        assertSearch(
                new Settings("guilds", "guilds"),
                List.of(get(ROOT, array(guild))),
                project(GUILD, null, null, guild));
        assertSearch(
                new Settings("channels", "channels"),
                List.of(get(ROOT, array(guild)), get(CHANNELS, array(channel))),
                project("100", GUILD, null, channel));
        assertSearch(
                new Settings("members", "members"),
                List.of(
                        get(ROOT, array(guild)),
                        get("/guilds/" + GUILD + "/members?limit=1000&after=0", array(member))),
                project("18446744073709551614", GUILD, null, member));
        assertSearch(
                new Settings("roles", "roles"),
                List.of(get(ROOT, array(guild)), get("/guilds/" + GUILD + "/roles", array(role))),
                project("201", GUILD, null, role));
        assertSearch(
                new Settings("threads", "threads"),
                List.of(get(ROOT, array(guild)), get(ACTIVE, threads(false, thread))),
                project("400", GUILD, "100", thread));
        assertSearch(
                new Settings("scheduled", "scheduled_events"),
                List.of(
                        get(ROOT, array(guild)),
                        get("/guilds/" + GUILD + "/scheduled-events", array(event))),
                project("500", GUILD, null, event));
        assertSearch(
                new Settings("messages", "messages"),
                List.of(
                        get(ROOT, array(guild)), get(CHANNELS, array(channel)),
                        get(messages("100", 100), array(message)), get(PUBLIC, threads(false)),
                        get(PRIVATE, threads(false)), get(ACTIVE, threads(false))),
                project("800", GUILD, "100", message));
    }

    @Test
    void traversesAllFourMessageBranchesAndOverlapsArchiveTimestampTies() throws Exception {
        Settings s = new Settings("messages-fanout", "messages");
        s.size = 2;
        String direct1 = message("900", "100", "first"), direct2 = message("850", "100", "second");
        String direct3 = message("700", "100", "next page");
        String a = thread("501", "100", 11, BOUNDARY), b = thread("502", "100", 11, BOUNDARY);
        String older = thread("503", "100", 11, OLDER);
        String privateThread = thread("511", "100", 12, BOUNDARY);
        String announcement = thread("520", "200", 10, BOUNDARY);
        String active = thread("530", "300", 11, null);
        String am = message("801", "501", "known boundary"),
                bm = message("802", "502", "unseen tie");
        String om = message("803", "503", "older archive"),
                pm = message("804", "511", "private archive");
        String nm = message("805", "520", "announcement archive"),
                tm = message("806", "530", "active");
        assertSearch(
                s,
                List.of(
                        get("/users/@me/guilds?limit=2&after=0", array(guild(GUILD))),
                        get(
                                CHANNELS,
                                array(channel("100", 0), channel("200", 5), channel("300", 15))),
                        get(messages("100", 2), array(direct1, direct2)),
                        get(messages("100", 2) + "&before=850", array(direct3)),
                        get(PUBLIC, threads(true, a)),
                        get(messages("501", 2), array(am)),
                        get(PUBLIC + OVERLAP, threads(false, b, a, older)),
                        get(messages("502", 2), array(bm)),
                        get(messages("503", 2), array(om)),
                        get(PRIVATE, threads(false, privateThread)),
                        get(messages("511", 2), array(pm)),
                        get(messages("200", 2), "private-provider-message").put("status", 403),
                        get(
                                "/channels/200/threads/archived/public?limit=100",
                                threads(false, announcement)),
                        get(messages("520", 2), array(nm)),
                        get(ACTIVE, threads(false, active)),
                        get(messages("530", 2), array(tm))),
                project("900", GUILD, "100", direct1),
                project("850", GUILD, "100", direct2),
                project("700", GUILD, "100", direct3),
                project("801", GUILD, "501", am),
                project("802", GUILD, "502", bm),
                project("803", GUILD, "503", om),
                project("804", GUILD, "511", pm),
                project("805", GUILD, "520", nm),
                project("806", GUILD, "530", tm));
    }

    @Test
    void usesGreatestUnsignedSnowflakeForGuildsAndMembers() throws Exception {
        Settings guilds = new Settings("guild-unsigned", "guilds");
        guilds.size = 2;
        String before = guild("9007199254740999"),
                after = guild("18446744073709551613"),
                last = guild("18446744073709551614");
        assertSearch(
                guilds,
                List.of(
                        get("/users/@me/guilds?limit=2&after=0", array(after, before)),
                        get("/users/@me/guilds?limit=2&after=18446744073709551613", array(last))),
                project("9007199254740999", null, null, before),
                project("18446744073709551613", null, null, after),
                project("18446744073709551614", null, null, last));

        Settings members = new Settings("member-unsigned", "members");
        members.size = 2;
        String a = member("9007199254740999"),
                b = member("18446744073709551613"),
                c = member("18446744073709551614");
        String endpoint = "/guilds/" + GUILD + "/members?limit=2";
        assertSearch(
                members,
                List.of(
                        get("/users/@me/guilds?limit=2&after=0", array(guild(GUILD))),
                        get(endpoint + "&after=0", array(b, a)),
                        get(endpoint + "&after=18446744073709551613", array(c))),
                project("9007199254740999", GUILD, null, a),
                project("18446744073709551613", GUILD, null, b),
                project("18446744073709551614", GUILD, null, c));
    }

    @Test
    void runsExplicitRestShardSelectorsWithoutARequestToTheGateway() throws Exception {
        Settings s = new Settings("shards", "guilds");
        s.config = "/discord-shards.conf";
        String a = guild("200"), b = guild("100");
        assertSearch(
                s,
                List.of(get(ROOT + "&shard=0", array(a)), get(ROOT + "&shard=2", array(b))),
                project("200", null, null, a),
                project("100", null, null, b));
    }

    @Test
    void skipsOnlyPermissionLimitedMessageAndThreadBranches() throws Exception {
        Settings s = new Settings("permission-branches", "messages");
        String remaining = message("333", "200", "still visible");
        assertSearch(
                s,
                List.of(
                        get(ROOT, array(guild(GUILD))),
                        get(CHANNELS, array(channel("100", 0), channel("200", 5))),
                        get(messages("100", 100), "").put("status", 404),
                        get(PUBLIC, "").put("status", 403),
                        get(PRIVATE, "").put("status", 403),
                        get(messages("200", 100), array(remaining)),
                        get("/channels/200/threads/archived/public?limit=100", threads(false)),
                        get(ACTIVE, "").put("status", 404)),
                project("333", GUILD, "200", remaining));
        Settings strict = new Settings("strict-member-intent", "members");
        fails(
                strict,
                List.of(
                        get(ROOT, array(guild(GUILD))),
                        get(
                                        "/guilds/" + GUILD + "/members?limit=1000&after=0",
                                        "private-provider-message")
                                .put("status", 403)),
                "HTTP 403");
    }

    @Test
    void failsWhenAnArchiveGroupCannotFitOrTheOverlapLosesKnownThreads() throws Exception {
        String known = thread("501", "100", 11, BOUNDARY);
        List<String> crowded = new ArrayList<>();
        crowded.add(known);
        for (int i = 0; i < 99; i++) {
            crowded.add(thread(Integer.toString(601 + i), "100", 11, BOUNDARY));
        }
        List<ObjectNode> prefix =
                List.of(
                        get(ROOT, array(guild(GUILD))),
                        get(CHANNELS, array(channel("100", 0))),
                        get(messages("100", 100), "[]"),
                        get(PUBLIC, threads(true, known)),
                        get(messages("501", 100), "[]"));
        List<ObjectNode> tied = new ArrayList<>(prefix);
        tied.add(get(PUBLIC + OVERLAP, threads(true, crowded.toArray(new String[0]))));
        fails(new Settings("archive-too-many-ties", "messages"), tied, "timestamp group exceeds");
        List<ObjectNode> changed = new ArrayList<>(prefix);
        changed.add(get(PUBLIC + OVERLAP, threads(false, thread("503", "100", 11, OLDER))));
        fails(new Settings("archive-overlap-missing", "messages"), changed, "overlap lost");
    }

    @Test
    void usesTheExactNextSecondForAMicrosecondArchiveRollover() throws Exception {
        Settings s = new Settings("archive-rollover", "messages");
        String end = "2025-01-02T00:00:00.999999Z";
        String known = thread("501", "100", 11, end), tie = thread("502", "100", 11, end);
        String output = message("801", "502", "read exact rollover tie");
        assertSearch(
                s,
                List.of(
                        get(ROOT, array(guild(GUILD))),
                        get(CHANNELS, array(channel("100", 0))),
                        get(messages("100", 100), "[]"),
                        get(PUBLIC, threads(true, known)),
                        get(messages("501", 100), "[]"),
                        get(
                                PUBLIC + "&before=2025-01-02T00%3A00%3A01Z",
                                threads(false, tie, known)),
                        get(messages("502", 100), array(output)),
                        get(PRIVATE, threads(false)),
                        get(ACTIVE, threads(false))),
                project("801", GUILD, "502", output));
    }

    @Test
    void rejectsMalformedArchivePagesBeforeStartingTheirMessages() throws Exception {
        List<ObjectNode> prefix =
                List.of(
                        get(ROOT, array(guild(GUILD))),
                        get(CHANNELS, array(channel("100", 0))),
                        get(messages("100", 100), "[]"));
        List<ObjectNode> absent = new ArrayList<>(prefix);
        absent.add(get(PUBLIC, "{\"threads\":[]}"));
        fails(new Settings("archive-flag", "messages"), absent, "invalid has_more");
        List<ObjectNode> wrongScope = new ArrayList<>(prefix);
        wrongScope.add(get(PUBLIC, threads(false, thread("501", "199", 11, BOUNDARY))));
        fails(new Settings("archive-wrong-channel", "messages"), wrongScope, "different channel");
        List<ObjectNode> unadvancing = new ArrayList<>(prefix);
        unadvancing.add(get(PUBLIC, threads(true)));
        fails(new Settings("archive-empty-more", "messages"), unadvancing, "did not advance");
    }

    @Test
    void validatesSnowflakesAndChannelScopesBeforeAnyPageOutput() throws Exception {
        fails(
                new Settings("non-string-id", "guilds"),
                List.of(get(ROOT, "[{\"id\":42}]")),
                "invalid Discord snowflake");
        fails(
                new Settings("overflow-id", "guilds"),
                List.of(get(ROOT, array(guild("18446744073709551616")))),
                "invalid Discord snowflake");
        fails(
                new Settings("duplicate-id", "guilds"),
                List.of(get(ROOT, array(guild("100"), guild("100")))),
                "duplicate entity IDs");
        fails(
                new Settings("message-wrong-channel", "messages"),
                List.of(
                        get(ROOT, array(guild(GUILD))),
                        get(CHANNELS, array(channel("100", 0))),
                        get(
                                messages("100", 100),
                                array(
                                        message("800", "100", "valid"),
                                        message("700", "999", "invalid")))),
                "different channel");
    }

    @Test
    void refusesNonadvancingSnowflakesAndKeepsSameTimeMessages() throws Exception {
        Settings members = new Settings("member-cursor", "members");
        members.size = 1;
        String endpoint = "/guilds/70/members?limit=1";
        program(
                members.name,
                List.of(
                        get("/users/@me/guilds?limit=1&after=0", array(guild("70"))),
                        get(endpoint + "&after=0", array(member("90"))),
                        get(endpoint + "&after=90", array(member("90")))));
        assertSafeFailure(run(members), "snowflake did not advance");
        consumed(members.name, 3);

        Settings tied = new Settings("message-order-ties", "messages");
        tied.size = 2;
        String a = message("700", "100", "same time a"), b = message("800", "100", "same time b");
        assertSearch(
                tied,
                List.of(
                        get("/users/@me/guilds?limit=2&after=0", array(guild(GUILD))),
                        get(CHANNELS, array(channel("100", 0))),
                        get(messages("100", 2), array(a, b)),
                        get(messages("100", 2) + "&before=700", "[]"),
                        get(PUBLIC, threads(false)),
                        get(PRIVATE, threads(false)),
                        get(ACTIVE, threads(false))),
                project("700", GUILD, "100", a),
                project("800", GUILD, "100", b));
    }

    @Test
    void boundsRequestsAcrossInventoryAndOutput() throws Exception {
        Settings s = new Settings("page-budget", "messages");
        s.pages = 2;
        fails(
                s,
                List.of(get(ROOT, array(guild(GUILD))), get(CHANNELS, array(channel("100", 0)))),
                "max_pages exhausted");
    }

    @Test
    void handlesFractionalHeaderAndJsonRateAdviceWithinOneBudget() throws Exception {
        Settings s = new Settings("fractional-rate", "guilds");
        s.attempts = 4;
        assertSearch(
                s,
                List.of(
                        get(ROOT, "private-provider-message")
                                .put("status", 429)
                                .put("Retry-After", "0.7"),
                        get(
                                        ROOT,
                                        "{\"message\":\"private-provider-message\",\"retry_after\":0.9,\"global\":true}")
                                .put("status", 429),
                        get(ROOT, "temporary").put("status", 502),
                        get(ROOT, "[]")));
        List<String> times = engine.lines(s.name + ".times");
        assertTrue(Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= 660);
        assertTrue(Long.parseLong(times.get(2)) - Long.parseLong(times.get(1)) >= 850);

        Settings over = new Settings("rate-deadline", "guilds");
        over.attempts = 2;
        over.operation = 3000;
        fails(
                over,
                List.of(get(ROOT, "{\"retry_after\":4.25}").put("status", 429)),
                "retry delay exceeds request deadline");
    }

    @Test
    void retainsDiscordMessageContentRedactionExactlyAsReturned() throws Exception {
        String redacted =
                "{\"id\":\"700\",\"channel_id\":\"100\",\"content\":\"\","
                        + "\"embeds\":[],\"attachments\":[],\"components\":[],\"author\":{\"id\":\"701\"}}";
        assertSearch(
                new Settings("redacted-content", "messages"),
                List.of(
                        get(ROOT, array(guild(GUILD))), get(CHANNELS, array(channel("100", 0))),
                        get(messages("100", 100), array(redacted)), get(PUBLIC, threads(false)),
                        get(PRIVATE, threads(false)), get(ACTIVE, threads(false))),
                project("700", GUILD, "100", redacted));
    }

    @Test
    void rejectsNonBotTokenSyntaxAndPermanentHttpFailuresWithoutLeakingData() throws Exception {
        Settings malformed = new Settings("bad-token", "guilds");
        malformed.token = "Bot invalid";
        fails(malformed, List.of(), "raw bot token");
        Settings max = new Settings("bad-page", "guilds");
        max.size = 1001;
        fails(max, List.of(), "page_size is outside");
        for (int code : List.of(401, 403, 404, 422)) {
            Settings s = new Settings("status-" + code, "guilds");
            s.attempts = 4;
            fails(
                    s,
                    List.of(get(ROOT, "private-provider-message").put("status", code)),
                    "HTTP " + code);
        }
    }

    @Test
    void verifiesTrustAndHostAndRejectsRedirects() throws Exception {
        Settings s = new Settings("bad-trust", "guilds");
        s.trust = wrongTrust;
        fails(s, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("bad-hostname", "guilds");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("trusted");
        fails(
                new Settings("redirect", "guilds"),
                List.of(get(ROOT, "").put("mode", "redirect").put("status", 302)),
                "HTTP 302");
    }

    @Test
    void boundsCompressedAndDecodedResponsesAndRejectsMalformedUtf8OrJson() throws Exception {
        String a = guild("9007199254740999");
        assertSearch(
                new Settings("gzip", "guilds"),
                List.of(get(ROOT, array(a)).put("mode", "gzip")),
                project("9007199254740999", null, null, a));
        Settings huge = new Settings("gzip-limit", "guilds");
        huge.bytes = 1024;
        fails(
                huge,
                List.of(
                        get(ROOT, "[{\"id\":\"100\",\"name\":\"" + "x".repeat(2000) + "\"}]")
                                .put("mode", "gzip")),
                "max_response_bytes");
        fails(
                new Settings("utf8", "guilds"),
                List.of(
                        get(ROOT, "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "not valid UTF-8 JSON");
        fails(
                new Settings("duplicate-field", "guilds"),
                List.of(get(ROOT, "[{\"id\":\"100\",\"id\":\"101\"}]")),
                "invalid JSON response");
    }

    @Test
    void closesStalledIoOnRequestDeadlineAndZetaCancellation() throws Exception {
        Settings deadline = new Settings("deadline", "guilds");
        deadline.request = 2000;
        deadline.operation = 3000;
        fails(
                deadline,
                List.of(get(ROOT, "[]").put("mode", "trickle")),
                "request deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));

        Settings cancel = new Settings("cancel", "guilds");
        program(cancel.name, List.of(get(ROOT, "[]").put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(cancel.file(), id, cancel.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancel.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancel.name + ".disconnect"));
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
    void restoresAnExactGuildContinuationFromARealSavepoint() throws Exception {
        Settings s = new Settings("guild-save", "guilds");
        s.size = 1;
        String a = guild("123");
        JsonNode first = project("123", null, null, a);
        String second = "/users/@me/guilds?limit=1&after=123";
        String id =
                saveBlocked(
                        s,
                        List.of(
                                get("/users/@me/guilds?limit=1&after=0", array(a)),
                                get(second, "[]").put("mode", "partial")));
        assertRows(s.name, List.of(first));
        program("guild-resume", List.of(get(second, "[]")));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("guild-resume", 1);
        assertRows(s.name, List.of(first));
    }

    @Test
    void restoresFourLevelArchiveAncestryAndBoundaryFromARealSavepoint() throws Exception {
        Settings s = new Settings("archive-save", "messages");
        String a = thread("501", "100", 11, BOUNDARY);
        String b = thread("502", "100", 11, BOUNDARY);
        ObjectNode guilds = get(ROOT, array(guild(GUILD)));
        ObjectNode channels = get(CHANNELS, array(channel("100", 0)));
        ObjectNode archive = get(PUBLIC + OVERLAP, threads(false, a, b));
        String firstMessage = message("900", "501", "saved");
        String pendingMessage = message("901", "502", "pending");
        JsonNode first = project("900", GUILD, "501", firstMessage);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                guilds,
                                channels,
                                get(messages("100", 100), "[]"),
                                get(PUBLIC, threads(true, a)),
                                get(messages("501", 100), array(firstMessage)),
                                archive,
                                get(messages("502", 100), array(pendingMessage))
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(first));
        program(
                "archive-resume",
                List.of(
                        guilds,
                        channels,
                        archive,
                        get(messages("502", 100), array(pendingMessage)),
                        get(PRIVATE, threads(false)),
                        get(ACTIVE, threads(false))));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("archive-resume", 6);
        assertRows(s.name, List.of(first, project("901", GUILD, "502", pendingMessage)));
    }

    @Test
    void restoresACompletedJobWithoutFetchingGuildsAnotherTime() throws Exception {
        Settings s = new Settings("terminal", "guilds");
        String row = guild("120");
        List<JsonNode> wanted = List.of(project("120", null, null, row));
        program(s.name, List.of(get(ROOT, array(row))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/discord-terminal.conf", id, s.variables()));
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
        program("terminal-resume", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob("/discord-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
            consumed("terminal-resume", 0);
            assertRows(s.name, wanted);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesExactSerializedPrefixAndSuffixAndRejectsChangedAncestry() throws Exception {
        List<String> messages = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            messages.add(message(Integer.toString(900 - i), "100", "discussion Ω"));
        }
        ObjectNode guilds = get("/users/@me/guilds?limit=40&after=0", array(guild(GUILD)));
        ObjectNode channels = get(CHANNELS, array(channel("100", 0)));
        for (String mode :
                List.of("resume", "changed-prefix", "changed-suffix", "changed-parent")) {
            List<String> replay = new ArrayList<>(messages);
            if (mode.equals("changed-prefix") || mode.equals("changed-suffix")) {
                int index = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(index, replay.get(index).replace("discussion", "changed"));
            }
            String name = "probe-" + mode;
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    guilds,
                                    channels,
                                    get(
                                            messages("100", 40),
                                            array(messages.toArray(new String[0]))),
                                    guilds));
            if (mode.equals("changed-parent")) {
                steps.add(get(CHANNELS, array(channel("101", 0))));
            } else {
                steps.add(channels);
                steps.add(get(messages("100", 40), array(replay.toArray(new String[0]))));
            }
            if (mode.equals("resume")) {
                steps.add(get(PUBLIC, threads(false)));
                steps.add(get(PRIVATE, threads(false)));
                steps.add(get(ACTIVE, threads(false)));
            }
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String guild(String id) {
        return "{\"id\":\""
                + id
                + "\",\"name\":\"fixture guild\",\"icon\":null,"
                + "\"owner\":false,\"permissions\":\"1024\",\"features\":[]}";
    }

    private static String channel(String id, int type) {
        return "{\"id\":\""
                + id
                + "\",\"type\":"
                + type
                + ",\"guild_id\":\""
                + GUILD
                + "\",\"name\":\"fixture channel\",\"flags\":0,\"position\":0,\"parent_id\":null}";
    }

    private static String thread(String id, String parent, int type, String timestamp) {
        String metadata =
                "{\"archived\":"
                        + (timestamp != null)
                        + ",\"archive_timestamp\":\""
                        + (timestamp == null ? OLDER : timestamp)
                        + "\",\"auto_archive_duration\":60,\"locked\":false}";
        return "{\"id\":\""
                + id
                + "\",\"type\":"
                + type
                + ",\"guild_id\":\""
                + GUILD
                + "\",\"parent_id\":\""
                + parent
                + "\",\"flags\":0,\"name\":\"fixture thread\","
                + "\"owner_id\":\"777\",\"message_count\":0,\"member_count\":1,\"total_message_sent\":0,"
                + "\"thread_metadata\":"
                + metadata
                + "}";
    }

    private static String member(String id) {
        return "{\"user\":"
                + user(id)
                + ",\"joined_at\":\"2025-01-01T00:00:00Z\",\"roles\":[],\"avatar\":null,"
                + "\"banner\":null,\"communication_disabled_until\":null,\"flags\":0,\"nick\":null,"
                + "\"pending\":false,\"premium_since\":null,\"mute\":false,\"deaf\":false}";
    }

    private static String user(String id) {
        return "{\"id\":\""
                + id
                + "\",\"username\":\"fixture\",\"global_name\":null,\"avatar\":null,"
                + "\"discriminator\":\"0\",\"public_flags\":0,\"flags\":0,\"primary_guild\":null}";
    }

    private static String message(String id, String where, String content) {
        return "{\"id\":\""
                + id
                + "\",\"channel_id\":\""
                + where
                + "\",\"content\":\""
                + content
                + "\",\"timestamp\":\"2025-01-01T00:00:00Z\",\"edited_timestamp\":null,"
                + "\"author\":"
                + user("777")
                + ",\"attachments\":[],"
                + "\"type\":0,\"mentions\":[],\"mention_roles\":[],\"embeds\":[],\"flags\":0,"
                + "\"components\":[],\"pinned\":false,\"mention_everyone\":false,\"tts\":false}";
    }

    private static String messages(String channel, int size) {
        return "/channels/" + channel + "/messages?limit=" + size;
    }

    private static String array(String... rows) {
        return "[" + String.join(",", rows) + "]";
    }

    private static String threads(boolean more, String... rows) {
        return "{\"threads\":" + array(rows) + ",\"members\":[],\"has_more\":" + more + "}";
    }

    private static ObjectNode get(String target, String response) {
        return JSON.createObjectNode().put("target", "/api/v10" + target).put("response", response);
    }

    private static ObjectNode project(String id, String guild, String channel, String raw)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("entity_id", id)
                        .put("guild_id", guild)
                        .put("channel_id", channel);
        row.set("data", JSON.readTree(raw));
        return row;
    }

    private void assertSearch(Settings s, List<ObjectNode> steps, JsonNode... records)
            throws Exception {
        program(s.name, steps);
        success(run(s));
        consumed(s.name, steps.size());
        assertRows(s.name, List.of(records));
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
        assertFalse(output.contains(DiscordPeer.SECRET), "token leaked");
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
                                DiscordPeer.PASSWORD,
                                "-keypass",
                                DiscordPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DiscordPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/discord-peer/" + name + ".pem";
    }

    /**
     * Configures one guild resource and a synthetic bot credential.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name, resource;
        String token = DiscordPeer.SECRET, trust = DiscordIT.trust, config = "/discord.conf";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int pages = 10000, size = 1000;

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
                "api.token=" + token,
                "api.certificate=" + trust,
                "api.read_timeout=" + request,
                "api.deadline=" + operation,
                "api.attempts=" + attempts,
                "api.bytes=" + bytes,
                "api.pages=" + pages,
                "api.size=" + size
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/discord-peer";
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
            container.withExtraHost(DiscordPeer.HOST, "127.0.0.1");
            container.withExtraHost("discord-trap.invalid", "127.0.0.1");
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
                stage(container, DiscordPeer.class);
                stage(container, DiscordRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Discord fixture", failure);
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
                    DiscordPeer.class.getName(),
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
                    DiscordRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/discord-" + name;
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
