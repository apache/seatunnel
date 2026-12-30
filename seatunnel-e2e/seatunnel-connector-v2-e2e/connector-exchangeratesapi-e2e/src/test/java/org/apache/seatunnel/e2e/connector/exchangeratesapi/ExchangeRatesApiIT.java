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
package org.apache.seatunnel.e2e.connector.exchangeratesapi;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.exchangeratesapi.ExchangeRatesApiRecoveryProbe;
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
 * Verifies real dated marketplace requests and latest snapshots through native Zeta jobs.
 *
 * <p>Independent TLS fixtures assert header credentials and exact dates without a live account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ExchangeRatesApiIT extends TestSuiteBase {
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
        trust = identity("trusted", ExchangeRatesApiPeer.HOST);
        wrongTrust = identity("untrusted", ExchangeRatesApiPeer.HOST);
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

    private static final String FIRST = "2024-02-29", LAST = "2024-03-01";

    @Test
    void readsActualDatedEndpointsAndPreservesNullableAndPreciseDynamicRates() throws Exception {
        Settings s = new Settings("history");
        ObjectNode
                first =
                        quote(
                                FIRST,
                                false,
                                "{\"USD\":1.12345678901234567890123456789,\"JPY\":9007199254740993.12345678900,\"XAU\":0.0000000000000000000123456789,\"GBP\":null}"),
                last = quote(LAST, false, "{\"USD\":0,\"EUR\":1}");
        program(s.name, List.of(first, last));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(
                        expected(FIRST, FIRST, "EUR", first.path("response").asText()),
                        expected(LAST, LAST, "EUR", last.path("response").asText())));
        Settings emptyRates = new Settings("empty-rates");
        emptyRates.end = FIRST;
        ObjectNode empty = quote(FIRST, false, "{}");
        program(emptyRates.name, List.of(empty));
        success(run(emptyRates));
        consumed(emptyRates.name, 1);
        assertRows(
                emptyRates.name,
                List.of(expected(FIRST, FIRST, "EUR", empty.path("response").asText())));
    }

    @Test
    void distinguishesLatestSnapshotsFromHistoryAndFiltersNativeQuoteDates() throws Exception {
        Settings latest = new Settings("latest");
        latest.mode = "latest";
        ObjectNode step = quote(FIRST, true, "{\"USD\":1}");
        program(latest.name, List.of(step));
        success(run(latest));
        consumed(latest.name, 1);
        assertRows(
                latest.name, List.of(expected(null, FIRST, "EUR", step.path("response").asText())));
        Settings outside = new Settings("latest-outside");
        outside.mode = "latest";
        outside.start = LAST;
        outside.end = LAST;
        program(outside.name, List.of(step));
        success(run(outside));
        consumed(outside.name, 1);
        assertRows(outside.name, List.of());
        Settings weekend = new Settings("latest-weekend");
        weekend.mode = "latest";
        weekend.start = "2024-03-02";
        weekend.end = "2024-03-03";
        ObjectNode saturday = quote("2024-03-02", true, "{\"USD\":1}");
        program(weekend.name, List.of(saturday));
        success(run(weekend));
        consumed(weekend.name, 1);
        assertRows(weekend.name, List.of());
        Settings include = new Settings("latest-weekend-included");
        include.mode = "latest";
        include.start = weekend.start;
        include.end = weekend.end;
        include.ignore = false;
        program(include.name, List.of(saturday));
        success(run(include));
        consumed(include.name, 1);
        assertRows(
                include.name,
                List.of(expected(null, "2024-03-02", "EUR", saturday.path("response").asText())));
    }

    @Test
    void skipsWeekendRequestsByDefaultAndReadsSameDayAndLeapDayBoundsInclusively()
            throws Exception {
        Settings s = new Settings("weekend-skip");
        s.start = "2024-03-01";
        s.end = "2024-03-04";
        ObjectNode friday = quote("2024-03-01", false, "{\"USD\":1}"),
                monday = quote("2024-03-04", false, "{\"USD\":2}");
        program(s.name, List.of(friday, monday));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(
                        expected(s.start, s.start, "EUR", friday.path("response").asText()),
                        expected(s.end, s.end, "EUR", monday.path("response").asText())));
        Settings empty = new Settings("weekend-only");
        empty.start = "2024-03-02";
        empty.end = "2024-03-03";
        program(empty.name, List.of());
        success(run(empty));
        consumed(empty.name, 0);
        assertRows(empty.name, List.of());
        Settings same = new Settings("same-leap-day");
        same.end = FIRST;
        ObjectNode one = quote(FIRST, false, "{\"USD\":1}");
        program(same.name, List.of(one));
        success(run(same));
        consumed(same.name, 1);
        assertRows(
                same.name, List.of(expected(FIRST, FIRST, "EUR", one.path("response").asText())));
        Settings all = new Settings("weekend-included");
        all.start = "2024-03-02";
        all.end = "2024-03-03";
        all.ignore = false;
        ObjectNode saturday = quote(all.start, false, "{}"), sunday = quote(all.end, false, "{}");
        program(all.name, List.of(saturday, sunday));
        success(run(all));
        consumed(all.name, 2);
        assertRows(
                all.name,
                List.of(
                        expected(all.start, all.start, "EUR", saturday.path("response").asText()),
                        expected(all.end, all.end, "EUR", sunday.path("response").asText())));
    }

    @Test
    void sendsOnlyRequestedNativeCurrencyOptionsAndDoesNotRebaseOrSynthesizeMissingValues()
            throws Exception {
        Settings s = new Settings("currency-options");
        s.end = FIRST;
        s.base = "USD";
        s.symbols = "JPY,GBP";
        ObjectNode step = quote(FIRST, false, "{\"GBP\":null,\"JPY\":123.4567890123456789}"),
                raw = (ObjectNode) JSON.readTree(step.path("response").asText());
        raw.put("base", "USD");
        step.put("response", raw.toString());
        step.putObject("query").put("base", "USD").put("symbols", "GBP,JPY");
        program(s.name, List.of(step));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(FIRST, FIRST, "USD", step.path("response").asText())));
        Settings missing = new Settings("missing-symbol");
        missing.end = FIRST;
        missing.symbols = "USD,JPY";
        ObjectNode incomplete = quote(FIRST, false, "{\"USD\":1}");
        incomplete.putObject("query").put("symbols", "JPY,USD");
        fails(missing, List.of(incomplete), "requested symbol missing");
        Settings wrong = new Settings("wrong-base");
        wrong.end = FIRST;
        wrong.base = "USD";
        ObjectNode mismatch = quote(FIRST, false, "{\"USD\":1}");
        mismatch.putObject("query").put("base", "USD");
        fails(wrong, List.of(mismatch), "native base");
    }

    @Test
    void validatesQuoteFieldsBusinessFailuresAndRawRateBudgetsBeforeAnyPublication()
            throws Exception {
        int i = 0;
        for (String raw :
                List.of(
                        "[]",
                        "null",
                        "{\"success\":false,\"error\":{\"code\":104,\"info\":\"private-provider-message\"}}",
                        "{\"success\":\"true\",\"date\":\"2024-02-29\",\"base\":\"EUR\",\"rates\":{}}")) {
            Settings s = new Settings("bad-envelope-" + i++);
            s.end = FIRST;
            s.retries = 3;
            fails(s, List.of(quote(FIRST, false, "{}").put("response", raw)), "ExchangeRatesApi");
        }
        for (String field : List.of("date", "base", "rates")) {
            Settings s = new Settings("missing-" + field);
            s.end = FIRST;
            ObjectNode step = quote(FIRST, false, "{}"),
                    raw = (ObjectNode) JSON.readTree(step.path("response").asText());
            raw.remove(field);
            fails(s, List.of(step.put("response", raw.toString())), "ExchangeRatesApi");
        }
        for (String rates :
                List.of("null", "[]", "{\"USD\":\"1\"}", "{\"USD\":{}}", "{\"USDX\":1}")) {
            Settings s = new Settings("bad-rates-" + i++);
            s.end = FIRST;
            fails(s, List.of(quote(FIRST, false, rates)), "ExchangeRatesApi");
        }
        for (String field : List.of("historical", "timestamp", "date")) {
            Settings s = new Settings("bad-field-" + field);
            s.end = FIRST;
            ObjectNode step = quote(FIRST, false, "{}"),
                    raw = (ObjectNode) JSON.readTree(step.path("response").asText());
            if (field.equals("historical")) raw.put(field, false);
            else if (field.equals("timestamp")) raw.put(field, -1);
            else raw.put(field, LAST);
            fails(s, List.of(step.put("response", raw.toString())), "ExchangeRatesApi");
        }
        Settings over = new Settings("rates-over");
        over.end = FIRST;
        over.rates = 1;
        fails(
                over,
                List.of(quote(FIRST, false, "{\"USD\":1,\"JPY\":null}")),
                "max_rates_per_response");
        Settings exact = new Settings("rates-exact");
        exact.end = FIRST;
        exact.rates = 2;
        ObjectNode two = quote(FIRST, false, "{\"USD\":0,\"JPY\":null}");
        program(exact.name, List.of(two));
        success(run(exact));
        consumed(exact.name, 1);
        assertRows(
                exact.name, List.of(expected(FIRST, FIRST, "EUR", two.path("response").asText())));
        Settings optional = new Settings("optional-marker");
        optional.end = FIRST;
        ObjectNode step = quote(FIRST, false, "{}"),
                raw = (ObjectNode) JSON.readTree(step.path("response").asText());
        raw.putNull("success");
        raw.putNull("timestamp");
        step.put("response", raw.toString());
        program(optional.name, List.of(step));
        success(run(optional));
        consumed(optional.name, 1);
        assertRows(
                optional.name,
                List.of(expected(FIRST, FIRST, "EUR", step.path("response").asText())));
    }

    @Test
    void validatesDateModeCurrencyAndFiniteBudgetsBeforeDeliveringTheMarketplaceKey()
            throws Exception {
        for (String key :
                List.of(
                        "max_days",
                        "max_rates_per_response",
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
        Settings key = new Settings("empty-key");
        key.override = "access_key";
        key.overrideValue = "";
        fails(key, List.of(), "access_key");
        Settings mode = new Settings("bad-mode");
        mode.mode = "streaming";
        fails(mode, List.of(), "mode");
        int i = 0;
        for (String date :
                List.of("2024-02-30", "2024-2-29", "2024-02-29T00:00:00Z", "1998-12-31")) {
            Settings s = new Settings("bad-start-" + i++);
            s.start = date;
            fails(s, List.of(), "start_date");
        }
        Settings reverse = new Settings("reverse");
        reverse.end = "2024-02-28";
        fails(reverse, List.of(), "end_date");
        Settings future = new Settings("future");
        future.end = "9999-12-31";
        fails(future, List.of(), "end_date");
        Settings span = new Settings("span-budget");
        span.days = 1;
        fails(span, List.of(), "max_days");
        Settings empty = new Settings("implicit-empty");
        empty.start = "9999-12-31";
        empty.end = null;
        program(empty.name, List.of());
        success(run(empty));
        consumed(empty.name, 0);
        assertRows(empty.name, List.of());
        for (String base : List.of("eur", "EURO", "")) {
            Settings s = new Settings("bad-base-" + i++);
            s.base = base;
            fails(s, List.of(), "base");
        }
        for (String symbols : List.of("usd", "USD,USD", "USDX")) {
            Settings s = new Settings("bad-symbols-" + i++);
            s.symbols = symbols;
            fails(s, List.of(), "symbols");
        }
    }

    @Test
    void retriesOnlyEligibleGetsAndBoundsAdviceWithoutExposingCredentialsOrBodies()
            throws Exception {
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = single("retry-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            quote(FIRST, false, "{}").put("status", status).put("Retry-After", "1"),
                            quote(FIRST, false, "{}")));
            success(run(s));
            consumed(s.name, 2);
            delayAtLeast(s.name, 1000);
        }
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = single("permanent-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            quote(FIRST, false, "{}")
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings huge = single("huge-advice");
        huge.retries = 3;
        fails(
                huge,
                List.of(quote(FIRST, false, "{}").put("status", 429).put("Retry-After", "99999")),
                "retry delay exceeds");
        Settings disconnected = single("disconnect");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(
                        quote(FIRST, false, "{}").put("mode", "disconnect"),
                        quote(FIRST, false, "{}")));
        success(run(disconnected));
        consumed(disconnected.name, 2);
        fails(
                single("redirect"),
                List.of(quote(FIRST, false, "{}").put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsWireDecodedJsonUtf8MediaAndInvalidSuccessfulResponsesWithoutReplay()
            throws Exception {
        String empty = quote(FIRST, false, "{}").path("response").asText(),
                exact = empty + " ".repeat(1024 - empty.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = single("exact-" + mode);
            s.bytes = 1024;
            program(
                    s.name,
                    List.of(quote(FIRST, false, "{}").put("response", exact).put("mode", mode)));
            success(run(s));
            consumed(s.name, 1);
            Settings over = single("over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(
                            quote(FIRST, false, "{}")
                                    .put("response", exact + " ")
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings s = single("stored-" + chunked);
            s.bytes = 1024;
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            quote(FIRST, false, "{}")
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = single("gzip-" + mode);
            s.retries = 3;
            fails(s, List.of(quote(FIRST, false, "{}").put("mode", mode)), "ExchangeRatesApi");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    single("mime-" + mime.length()),
                    List.of(quote(FIRST, false, "{}").put("mime", mime)),
                    "ExchangeRatesApi");
        fails(
                single("utf8"),
                List.of(
                        quote(FIRST, false, "{}")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw :
                List.of(
                        "{\"date\":\"2024-02-29\",\"date\":\"2024-02-29\",\"base\":\"EUR\",\"rates\":{}}",
                        empty + " {}"))
            fails(
                    single("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(quote(FIRST, false, "{}").put("response", raw)),
                    "JSON");
        fails(
                single("depth"),
                List.of(
                        quote(FIRST, false, "{}")
                                .put(
                                        "response",
                                        "{\"date\":\"2024-02-29\",\"base\":\"EUR\",\"rates\":{},\"nested\":"
                                                + "[".repeat(95)
                                                + "0"
                                                + "]".repeat(95)
                                                + "}")),
                "JSON");
    }

    @Test
    void verifiesTlsAndClosesActiveSocketsBeforeCancellationAndDeadlineCleanup() throws Exception {
        Settings untrusted = single("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings wrong = single("wrong-name");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        Settings s = single("cancel");
        program(s.name, List.of(quote(FIRST, false, "{}").put("mode", "trickle")));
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
        Settings headers = single("header-deadline");
        headers.timeout = 1000;
        headers.operation = 1000;
        fails(headers, List.of(quote(FIRST, false, "{}").put("delay_ms", 2500)), "deadline");
        Settings body = single("body-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(body, List.of(quote(FIRST, false, "{}").put("mode", "trickle")), "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnect"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void restoresThePendingDateAndTheCommittedDateSuffixWithoutWeekendTraffic() throws Exception {
        Settings first = new Settings("save-first");
        ObjectNode one = quote(FIRST, false, "{\"USD\":1}"),
                two = quote(LAST, false, "{\"USD\":2}");
        String id = saveBlocked(first, List.of(one.deepCopy().put("mode", "partial")));
        assertRows(first.name, List.of());
        program(first.name, List.of(one, two));
        success(first.runJob(engine, id, true));
        consumed(first.name, 2);
        assertRows(
                first.name,
                List.of(
                        expected(FIRST, FIRST, "EUR", one.path("response").asText()),
                        expected(LAST, LAST, "EUR", two.path("response").asText())));
        Settings suffix = new Settings("save-suffix");
        id = saveBlocked(suffix, List.of(one, two.deepCopy().put("mode", "partial")));
        assertRows(
                suffix.name, List.of(expected(FIRST, FIRST, "EUR", one.path("response").asText())));
        program(suffix.name, List.of(two));
        success(suffix.runJob(engine, id, true));
        consumed(suffix.name, 1);
        assertRows(
                suffix.name,
                List.of(
                        expected(FIRST, FIRST, "EUR", one.path("response").asText()),
                        expected(LAST, LAST, "EUR", two.path("response").asText())));
        Settings weekend = new Settings("save-weekend");
        weekend.start = LAST;
        weekend.end = "2024-03-04";
        ObjectNode fri = quote(LAST, false, "{\"USD\":3}"),
                mon = quote(weekend.end, false, "{\"USD\":4}");
        id = saveBlocked(weekend, List.of(fri, mon.deepCopy().put("mode", "partial")));
        assertRows(
                weekend.name, List.of(expected(LAST, LAST, "EUR", fri.path("response").asText())));
        program(weekend.name, List.of(mon));
        success(weekend.runJob(engine, id, true));
        consumed(weekend.name, 1);
        assertRows(
                weekend.name,
                List.of(
                        expected(LAST, LAST, "EUR", fri.path("response").asText()),
                        expected(weekend.end, weekend.end, "EUR", mon.path("response").asText())));
    }

    @Test
    void restoresTerminalEngineStateWithoutAnotherSnapshotRequest() throws Exception {
        Settings s = single("save-terminal");
        s.config = "/exchangeratesapi-terminal.conf";
        ObjectNode step = quote(FIRST, false, "{\"USD\":1}");
        program(s.name, List.of(step));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
        try {
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(() -> engine.rows(s.name).size() == 1);
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected(FIRST, FIRST, "EUR", step.path("response").asText())));
        program(s.name, List.of());
        Future<Container.ExecResult> restored = tasks.submit(() -> s.runJob(engine, id, true));
        try {
            long before = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > before);
            success(engine.cancelJob(id));
            restored.get(30, TimeUnit.SECONDS);
        } finally {
            if (!restored.isDone()) {
                engine.cancelJob(id);
                restored.cancel(true);
            }
        }
        consumed(s.name, 0);
        assertRows(s.name, List.of(expected(FIRST, FIRST, "EUR", step.path("response").asText())));
    }

    @Test
    void exercisesSerializedDateBoundsScopeAndAtomicQuoteRecoveryAgainstPackagedPlugins()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "frozen-upper",
                        "weekend-skip",
                        "latest-terminal",
                        "filtered-latest",
                        "zero")) {
            Settings s = new Settings("probe-" + mode);
            List<ObjectNode> steps = new ArrayList<>();
            if (mode.equals("resume") || mode.equals("frozen-upper")) {
                steps.add(quote(FIRST, false, "{\"USD\":1}"));
                steps.add(quote(LAST, false, "{\"USD\":2}"));
            }
            if (mode.equals("weekend-skip")) {
                steps.add(quote(LAST, false, "{\"USD\":1}"));
                steps.add(quote("2024-03-04", false, "{\"USD\":2}"));
            }
            if (mode.equals("latest-terminal") || mode.equals("filtered-latest"))
                steps.add(quote(FIRST, true, "{\"USD\":1}"));
            program(s.name, steps);
            success(engine.probe(mode));
            consumed(s.name, steps.size());
        }
    }

    private static Settings single(String name) {
        Settings s = new Settings(name);
        s.end = FIRST;
        return s;
    }

    private static ObjectNode quote(String date, boolean latest, String rates) throws Exception {
        ObjectNode raw =
                JSON.createObjectNode()
                        .put("success", true)
                        .put("date", date)
                        .put("base", "EUR")
                        .put("timestamp", 0)
                        .put("marker", "synthetic-response-record");
        if (!latest) raw.put("historical", true);
        raw.set("rates", JSON.readTree(rates));
        ObjectNode step =
                JSON.createObjectNode()
                        .put("path", "/exchangerates_data/" + (latest ? "latest" : date))
                        .put("response", raw.toString());
        step.set("query", JSON.createObjectNode());
        return step;
    }

    private static JsonNode expected(String requested, String date, String base, String raw)
            throws Exception {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", "exchange_rates")
                        .put("date", date)
                        .put("base", base);
        if (requested == null) row.putNull("requested_date");
        else row.put("requested_date", requested);
        row.set("record", JSON.readTree(raw));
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
            assertTrue(parsed.isObject() && parsed.size() == 5, line);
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
        assertFalse(output.contains(ExchangeRatesApiPeer.SECRET), "native API key leaked");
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
                                ExchangeRatesApiPeer.PASSWORD,
                                "-keypass",
                                ExchangeRatesApiPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, ExchangeRatesApiPeer.PASSWORD.toCharArray());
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
     * Supplies native gateway modes, inclusive bounds, currency requests and finite budgets.
     *
     * <p>Synthetic API keys are passed as individual command arguments.
     */
    private static final class Settings {
        final String name;
        String trust = ExchangeRatesApiIT.trust,
                config = "/exchangeratesapi.conf",
                mode = "historical",
                start = FIRST,
                end = LAST,
                base,
                symbols,
                override;
        Object overrideValue;
        boolean ignore = true;
        int days = 20000,
                rates = 1000,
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
            String marker = "ExchangeRatesApi {}";
            if (!document.contains(marker)) {
                throw new IOException("Missing ExchangeRatesApi source in " + config);
            }
            Path job = Files.createTempFile(template.getParent(), "exchangeratesapi-job-", ".conf");
            try {
                Files.writeString(job, document.replace(marker, "ExchangeRatesApi " + source()));
                String resource = "/" + job.getFileName();
                String[] variables = {
                    "api.output=" + name, "api.access_key=" + ExchangeRatesApiPeer.SECRET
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
                            .put("plugin_output", "exchangeratesapi_rows")
                            .put("access_key", "${api.access_key}")
                            .put("tls_trust_certificate", trust)
                            .put("mode", mode)
                            .put("start_date", start)
                            .put("ignore_weekends", ignore)
                            .put("max_days", days)
                            .put("max_rates_per_response", rates)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (end != null) source.put("end_date", end);
            if (base != null) source.put("base", base);
            if (symbols != null) {
                ArrayNode values = source.putArray("symbols");
                for (String value : symbols.split(",")) values.add(value);
            }
            if (override != null) {
                if (overrideValue instanceof Integer) source.put(override, (Integer) overrideValue);
                else if (overrideValue instanceof Boolean)
                    source.put(override, (Boolean) overrideValue);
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
        private static final String PEER = "/tmp/exchangeratesapi-peer";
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
            container.withExtraHost(ExchangeRatesApiPeer.HOST, "127.0.0.1");
            container.withExtraHost("exchangeratesapi-trap.invalid", "127.0.0.1");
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
                stage(container, ExchangeRatesApiPeer.class);
                stage(container, ExchangeRatesApiRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java ExchangeRatesApi fixture", failure);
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
                    ExchangeRatesApiPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/exchangeratesapi.conf",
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
                    ExchangeRatesApiRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/exchangeratesapi-" + name;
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
