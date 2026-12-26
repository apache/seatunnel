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
package org.apache.seatunnel.e2e.connector.dingconnect;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dingconnect.DingConnectRecoveryProbe;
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
import java.time.OffsetDateTime;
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
 * Verifies native Ding Connect catalogs through the real Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, inclusive expiration bounds and
 * fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DingConnectIT extends TestSuiteBase {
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
        trust = identity("trusted", DingConnectPeer.HOST);
        wrongTrust = identity("untrusted", DingConnectPeer.HOST);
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

    private static final String FIRST = "2024-02-29T00:00:00Z", LAST = "2024-03-01T00:00:00Z";
    private static final String EXTRA =
            ",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"";

    @Test
    void readsAllEightDefaultResourcesWithTheirNativeIdentitiesAndRawApiKey() throws Exception {
        Settings s = new Settings("all-eight");
        s.resources = null;
        String country = "{\"CountryIso\":\"IE\"" + EXTRA + "}",
                currency = "{\"CurrencyIso\":\"EUR\"" + EXTRA + "}",
                region = "{\"CountryIso\":\"IE\",\"RegionCode\":\"1\"" + EXTRA + "}",
                product = "{\"SkuCode\":\"sku +/= 数据\"" + EXTRA + "}",
                provider = "{\"ProviderCode\":\"operator\"" + EXTRA + "}",
                error = "{\"Code\":\"AuthenticationFailed\"" + EXTRA + "}",
                promo = "{\"EndUtc\":\"2024-02-29T00:00:00Z\",\"Name\":\"first\"}",
                description =
                        "{\"LocalizationKey\":\"bundle +/=\",\"LanguageCode\":\"zh-CN\""
                                + EXTRA
                                + "}";
        program(
                s.name,
                List.of(
                        catalog("GetCountries", country),
                        catalog("GetCurrencies", currency),
                        catalog("GetRegions", region),
                        catalog("GetProducts", product),
                        catalog("GetProviders", provider),
                        catalog("GetErrorCodeDescriptions", error),
                        catalog("GetPromotions", promo),
                        catalog("GetProductDescriptions", description)));
        success(run(s));
        consumed(s.name, 8);
        assertRows(
                s.name,
                List.of(
                        expected("countries", "IE", country),
                        expected("currencies", "EUR", currency),
                        expected("regions", "[\"IE\",\"1\"]", region),
                        expected("products", "sku +/= 数据", product),
                        expected("providers", "operator", provider),
                        expected("error_code_descriptions", "AuthenticationFailed", error),
                        expected(
                                "promotions",
                                "1028fcdd89d2adc86e34d562bed251fdb765fd90eb817e80e4567012f81409f6",
                                promo),
                        expected(
                                "product_descriptions",
                                "[\"bundle +/=\",\"zh-CN\"]",
                                description)));
    }

    @Test
    void preservesDuplicateNativeRowsAndScopesCompositeKeysWithoutInventingDeduplication()
            throws Exception {
        Settings s = new Settings("native-duplicates");
        s.resources = "regions,product_descriptions";
        String a = "{\"CountryIso\":\"IE\",\"RegionCode\":\"1\"}",
                b = "{\"CountryIso\":\"GB\",\"RegionCode\":\"1\"}",
                c = "{\"LocalizationKey\":\"a\",\"LanguageCode\":\"en\"}",
                d = "{\"LocalizationKey\":\"a\",\"LanguageCode\":\"zh\"}";
        program(
                s.name,
                List.of(catalog("GetRegions", a, b, a), catalog("GetProductDescriptions", c, d)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(
                        expected("regions", "[\"IE\",\"1\"]", a),
                        expected("regions", "[\"GB\",\"1\"]", b),
                        expected("regions", "[\"IE\",\"1\"]", a),
                        expected("product_descriptions", "[\"a\",\"en\"]", c),
                        expected("product_descriptions", "[\"a\",\"zh\"]", d)));
    }

    @Test
    void includesBothExpirationBoundsAndNormalizesOffsetsWithoutSkippingUnsortedPromotions()
            throws Exception {
        Settings s = new Settings("inclusive");
        s.resources = "promotions";
        String lower = "{\"EndUtc\":\"2024-02-29T01:00:00+01:00\",\"Name\":\"lower\"}",
                upper = "{\"EndUtc\":\"2024-03-01T00:00:00Z\",\"Name\":\"upper\"}",
                nano = "{\"EndUtc\":\"2024-02-29T23:59:59.999999999Z\",\"Name\":\"nano\"}",
                old = "{\"EndUtc\":\"2024-02-28T23:59:59.999999999Z\"}",
                future = "{\"EndUtc\":\"2024-03-01T00:00:00.000000001Z\"}";
        program(s.name, List.of(catalog("GetPromotions", future, upper, old, lower, nano)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name,
                List.of(
                        expected(
                                "promotions",
                                "0bc85a96c718d140b1d8e872d354142de4c0780e42a3372a8ff6d4699f619286",
                                lower),
                        expected(
                                "promotions",
                                "3e89a7cf260a38b3051f0b1ff0d00d2327b2878e50a9f714e15e2fdb7870d2f4",
                                upper),
                        expected(
                                "promotions",
                                "2b3015a6b00c1767ba541a8ad503ecb9a61d034ad30f16d018a51b5b1c8c5c9d",
                                nano)));
        Settings point = new Settings("single-instant");
        point.resources = "promotions";
        point.end = FIRST;
        program(point.name, List.of(catalog("GetPromotions", lower, upper)));
        success(run(point));
        consumed(point.name, 1);
        assertRows(
                point.name,
                List.of(
                        expected(
                                "promotions",
                                "0bc85a96c718d140b1d8e872d354142de4c0780e42a3372a8ff6d4699f619286",
                                lower)));
    }

    @Test
    void hashesCanonicalPromotionObjectsButKeepsDuplicateRowsAndOriginalPayloadOrder()
            throws Exception {
        Settings s = new Settings("promotion-hash");
        s.resources = "promotions";
        String
                first =
                        "{\"EndUtc\":\"2024-02-29T00:00:00Z\",\"Details\":{\"b\":2,\"a\":[3,1]},\"Name\":\"canonical\"}",
                reordered =
                        "{\"Name\":\"canonical\",\"Details\":{\"a\":[3,1],\"b\":2},\"EndUtc\":\"2024-02-29T00:00:00Z\"}";
        program(s.name, List.of(catalog("GetPromotions", first, reordered, first)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name,
                List.of(
                        expected(
                                "promotions",
                                "a76a4d00f37a5975234e8d4a88eedfc884966670227912a20e602d6f20d2d730",
                                first),
                        expected(
                                "promotions",
                                "a76a4d00f37a5975234e8d4a88eedfc884966670227912a20e602d6f20d2d730",
                                reordered),
                        expected(
                                "promotions",
                                "a76a4d00f37a5975234e8d4a88eedfc884966670227912a20e602d6f20d2d730",
                                first)));
        Map<String, Integer> preserved = new HashMap<>();
        for (String line : engine.rows(s.name)) {
            preserved.merge(JSON.readTree(line).path("payload").textValue(), 1, Integer::sum);
        }
        assertEquals(
                Map.of(first, 2, reordered, 1),
                preserved,
                "payload order remains independent of canonical identity");
    }

    @Test
    void acceptsWarningAndEmptyResultsWithExactOptionalCorrelationHeader() throws Exception {
        Settings s = new Settings("warning");
        s.resources = "countries,currencies";
        s.correlation = "trace +/=: 01";
        String country = "{\"CountryIso\":\"IE\"}";
        program(
                s.name,
                List.of(
                        get(
                                        "GetCountries",
                                        "{\"ResultCode\":2,\"ErrorCodes\":[{\"Context\":\"private-provider-message\"}],\"Items\":["
                                                + country
                                                + "]}")
                                .put("correlation", s.correlation),
                        catalog("GetCurrencies").put("correlation", s.correlation)));
        Container.ExecResult result = run(s);
        success(result);
        consumed(s.name, 2);
        assertFalse((result.getStdout() + result.getStderr()).contains("private-provider-message"));
        assertRows(s.name, List.of(expected("countries", "IE", country)));
    }

    @Test
    void validatesEveryNativeIdentifierBeforePublishingAnyPrefixOfTheResource() throws Exception {
        String[][] cases = {
            {"countries", "GetCountries", "{\"CountryIso\":\"IE\"}", "{\"CountryIso\":1}"},
            {"currencies", "GetCurrencies", "{\"CurrencyIso\":\"EUR\"}", "{\"CurrencyIso\":\"\"}"},
            {
                "regions",
                "GetRegions",
                "{\"CountryIso\":\"IE\",\"RegionCode\":\"1\"}",
                "{\"RegionCode\":\"1\"}"
            },
            {"products", "GetProducts", "{\"SkuCode\":\"one\"}", "{\"SkuCode\":null}"},
            {"providers", "GetProviders", "{\"ProviderCode\":\"one\"}", "{}"},
            {
                "error_code_descriptions",
                "GetErrorCodeDescriptions",
                "{\"Code\":\"one\"}",
                "{\"Code\":false}"
            },
            {
                "product_descriptions",
                "GetProductDescriptions",
                "{\"LocalizationKey\":\"k\",\"LanguageCode\":\"en\"}",
                "{\"LocalizationKey\":\"k\"}"
            }
        };
        for (int i = 0; i < cases.length; i++) {
            Settings s = new Settings("bad-id-" + i);
            s.resources = cases[i][0];
            s.attempts = 3;
            fails(s, List.of(catalog(cases[i][1], cases[i][2], cases[i][3])), "identifier");
        }
    }

    @Test
    void rejectsMissingMalformedAndOverPrecisePromotionTimesEvenOutsideTheWindow()
            throws Exception {
        String[] times = {
            "null",
            "123",
            "\"2024-02-30T00:00:00Z\"",
            "\"2024-02-29\"",
            "\"2024-02-29T00:00:00\"",
            "\"2024-02-29T00:00:00.1234567890Z\"",
            "\"2024-02-29T23:59:60Z\""
        };
        for (int i = 0; i < times.length; i++) {
            Settings s = new Settings("bad-expiration-" + i);
            s.resources = "promotions";
            fails(
                    s,
                    List.of(
                            catalog(
                                    "GetPromotions",
                                    "{\"EndUtc\":\"2024-02-29T00:00:00Z\"}",
                                    "{\"EndUtc\":" + times[i] + "}")),
                    "EndUtc");
        }
    }

    @Test
    void rejectsDamagedEnvelopesAndProviderFailuresWithoutReplayingSuccessfulHttp()
            throws Exception {
        String[] invalid = {
            "[]",
            "null",
            "{}",
            "{\"ResultCode\":\"1\",\"Items\":[]}",
            "{\"ResultCode\":1.0,\"Items\":[]}",
            "{\"ResultCode\":3,\"Items\":[],\"ErrorCodes\":[{\"Context\":\"private-provider-message\"}]}",
            "{\"ResultCode\":1,\"Items\":null}",
            "{\"ResultCode\":1,\"Items\":{}}",
            "{\"ResultCode\":1,\"Items\":[null]}",
            "{\"ResultCode\":1,\"Items\":[{\"CountryIso\":\"IE\",\"CountryIso\":\"GB\"}]}",
            "{\"ResultCode\":1,\"ResultCode\":2,\"Items\":[]}",
            "{\"ResultCode\":1,\"Items\":[]} {}"
        };
        for (int i = 0; i < invalid.length; i++) {
            Settings s = new Settings("bad-envelope-" + i);
            s.attempts = 3;
            fails(s, List.of(get("GetCountries", invalid[i])), "DingConnect");
        }
    }

    @Test
    void enforcesTheNativeFiftyThousandItemLimitBeforeAnyRowsAreVisible() throws Exception {
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < 50000; i++) {
            String row = "{\"CountryIso\":\"C" + i + "\"}";
            rows.add(row);
            wanted.add(expected("countries", "C" + i, row));
        }
        Settings at = new Settings("item-limit-at");
        program(at.name, List.of(catalog("GetCountries", rows.toArray(new String[0]))));
        success(run(at));
        consumed(at.name, 1);
        assertRows(at.name, wanted);
        rows.add("{\"CountryIso\":\"overflow\"}");
        fails(
                new Settings("item-limit-over"),
                List.of(catalog("GetCountries", rows.toArray(new String[0]))),
                "50000 row limit");
    }

    @Test
    void preservesExactUtf8AndRejectsWrongMimeCharsetAndUnsupportedEncoding() throws Exception {
        String row = "{\"CountryIso\":\"IE\"" + EXTRA + "}";
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1")) {
            Settings s = new Settings("mime-" + mime.length());
            fails(s, List.of(catalog("GetCountries", row).put("mime", mime)), "Content-Type");
        }
        fails(
                new Settings("encoding"),
                List.of(catalog("GetCountries", row).put("encoding", "br")),
                "unsupported response compression");
        fails(
                new Settings("bad-utf8"),
                List.of(
                        get("GetCountries", "")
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
    void boundsDecodedGzipBytesAndRejectsCorruptOrIncompleteSuccessfulBodiesWithoutRetry()
            throws Exception {
        String row = "{\"CountryIso\":\"IE\"" + EXTRA + "}";
        Settings ok = new Settings("gzip-ok");
        program(ok.name, List.of(catalog("GetCountries", row).put("mode", "gzip")));
        success(run(ok));
        consumed(ok.name, 1);
        assertRows(ok.name, List.of(expected("countries", "IE", row)));
        Settings cap = new Settings("gzip-cap");
        cap.bytes = 1024;
        cap.attempts = 3;
        fails(
                cap,
                List.of(
                        catalog(
                                        "GetCountries",
                                        "{\"CountryIso\":\"IE\",\"text\":\""
                                                + "x".repeat(1200)
                                                + "\"}")
                                .put("mode", "gzip")),
                "max_response_bytes");
        Settings plain = new Settings("plain-cap");
        plain.bytes = 1024;
        fails(
                plain,
                List.of(
                        catalog(
                                "GetCountries",
                                "{\"CountryIso\":\"IE\",\"text\":\"" + "x".repeat(1200) + "\"}")),
                "max_response_bytes");
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings(mode);
            s.attempts = 3;
            fails(
                    s,
                    List.of(catalog("GetCountries", row).put("mode", mode)),
                    "complete HTTPS response body");
        }
    }

    @Test
    void acceptsTheExactDecodedByteLimitAndRejectsTheNextUtf8ByteAtomically() throws Exception {
        for (boolean unicode : List.of(false, true)) {
            String prefix = "{\"CountryIso\":\"IE\",\"text\":\"" + (unicode ? "数据" : "");
            String suffix = "\"}";
            String empty = "{\"ResultCode\":1,\"Items\":[" + prefix + suffix + "]}";
            int padding = 1024 - empty.getBytes(StandardCharsets.UTF_8).length;
            String row = prefix + "x".repeat(padding) + suffix;
            Settings at = new Settings("bytes-exact-" + unicode);
            at.bytes = 1024;
            ObjectNode response = catalog("GetCountries", row);
            assertEquals(
                    1024,
                    response.path("response").asText().getBytes(StandardCharsets.UTF_8).length);
            program(at.name, List.of(response));
            success(run(at));
            consumed(at.name, 1);
            assertRows(at.name, List.of(expected("countries", "IE", row)));
            Settings over = new Settings("bytes-next-" + unicode);
            over.bytes = 1024;
            fails(
                    over,
                    List.of(catalog("GetCountries", prefix + "x".repeat(padding + 1) + suffix)),
                    "max_response_bytes");
        }
    }

    @Test
    void treatsDocumentedHttp500PermissionsAndRedirectsAsPermanentWithoutForwardingSecrets()
            throws Exception {
        for (int code : List.of(400, 401, 403, 404, 429, 500, 502, 504)) {
            Settings s = new Settings("permanent-" + code);
            s.attempts = code == 429 ? 1 : 3;
            fails(
                    s,
                    List.of(get("GetCountries", "private-provider-message").put("status", code)),
                    "HTTP " + code);
        }
        Settings redirect = new Settings("redirect");
        redirect.attempts = 3;
        fails(
                redirect,
                List.of(get("GetCountries", "").put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void honorsRetryAfterSecondsDatesAndServiceUnavailableWithoutImplicitFollowup()
            throws Exception {
        for (String mode : List.of("seconds", "date", "503-zero", "503-no-header")) {
            Settings s = new Settings("retry-" + mode);
            s.attempts = 2;
            ObjectNode retry =
                    get("GetCountries", "private-provider-message")
                            .put("status", mode.startsWith("503") ? 503 : 429);
            if (mode.equals("seconds")) retry.put("Retry-After", "1");
            if (mode.equals("date")) retry.put("retry_after_date_seconds", 3);
            if (mode.equals("503-zero")) retry.put("Retry-After", "0");
            String row = "{\"CountryIso\":\"IE\"}";
            program(s.name, List.of(retry, catalog("GetCountries", row)));
            success(run(s));
            consumed(s.name, 2);
            assertRows(s.name, List.of(expected("countries", "IE", row)));
            delayAtLeast(s.name, mode.equals("date") ? 1500 : mode.equals("seconds") ? 900 : 180);
        }
        Settings exhausted = new Settings("exhausted");
        exhausted.attempts = 2;
        fails(
                exhausted,
                List.of(
                        get("GetCountries", "").put("status", 503),
                        get("GetCountries", "").put("status", 503)),
                "HTTP 503 retry budget exhausted");
    }

    @Test
    void rejectsUnknownConflictingOrUnaffordableRateLimitHintsWithoutBlindRetry() throws Exception {
        List<ObjectNode> hints = new ArrayList<>();
        hints.add(get("GetCountries", "").put("status", 429));
        for (String value : List.of("soon", "-1", "0.5"))
            hints.add(get("GetCountries", "").put("status", 429).put("Retry-After", value));
        ObjectNode duplicated = get("GetCountries", "").put("status", 503);
        duplicated.putArray("Retry-After").add("0").add("1");
        hints.add(duplicated);
        for (int i = 0; i < hints.size(); i++) {
            Settings s = new Settings("retry-hint-" + i);
            s.attempts = 3;
            fails(s, List.of(hints.get(i)), "Retry-After");
        }
        Settings longWait = new Settings("retry-deadline");
        longWait.attempts = 2;
        longWait.timeout = 1500;
        fails(
                longWait,
                List.of(
                        get("GetCountries", "")
                                .put("status", 429)
                                .put("Retry-After", "99999999999999999999999999")),
                "retry delay exceeds request deadline");
    }

    @Test
    void spacesRequestsAndStopsContinuouslyReadableSuccessBodiesAtTheResourceDeadline()
            throws Exception {
        Settings spaced = new Settings("paced");
        spaced.resources = "countries,currencies";
        spaced.interval = 350;
        program(spaced.name, List.of(catalog("GetCountries"), catalog("GetCurrencies")));
        success(run(spaced));
        consumed(spaced.name, 2);
        delayAtLeast(spaced.name, 325);
        assertRows(spaced.name, List.of());
        Settings slow = new Settings("trickle");
        slow.timeout = 1500;
        slow.attempts = 3;
        fails(slow, List.of(get("GetCountries", "{").put("mode", "trickle")), "request");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(slow.name + ".disconnect"));
        assertTrue(
                Long.parseLong(engine.lines(slow.name + ".disconnect").get(0))
                                - Long.parseLong(engine.lines(slow.name + ".started").get(0))
                        < 10000,
                "progress cannot extend resource deadline");
    }

    @Test
    void rejectsUntrustedAndWrongHostnameCertificatesWithoutAuthenticatedTraffic()
            throws Exception {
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
    void rejectsInvalidTraversalOriginsTrustAndHeadersBeforeOpeningHttps() throws Exception {
        String[][] changes = {
            {"start_date", "2024-02-30T00:00:00Z"},
            {"end_date", "2024-02-28T00:00:00Z"},
            {"correlation_id", "unsafe\r\nheader"},
            {"token", "has spaces"},
            {"endpoint", "http://dingconnect-fixture.invalid"},
            {"endpoint", "https://user:secret@dingconnect-fixture.invalid"},
            {"endpoint", "https://dingconnect-fixture.invalid/api"},
            {"endpoint", "https://dingconnect-fixture.invalid?token=secret"},
            {"endpoint", "https://dingconnect-fixture.invalid/#fragment"},
            {"trust_certificate", "not-pem"}
        };
        for (int i = 0; i < changes.length; i++) {
            Settings s = new Settings("invalid-option-" + i);
            s.override = changes[i][0];
            s.overrideValue = changes[i][1];
            fails(s, List.of(), s.override);
        }
        Settings missingStart = new Settings("missing-start");
        missingStart.resources = "promotions";
        missingStart.start = null;
        fails(missingStart, List.of(), "start_date");
        Settings defaultTrust = new Settings("default-trust");
        defaultTrust.endpoint = "https://api.dingconnect.com";
        fails(defaultTrust, List.of(), "trust_certificate");
        Settings duplicate = new Settings("duplicate-resource");
        duplicate.resources = "countries,countries";
        fails(duplicate, List.of(), "resources");
        Settings unknown = new Settings("unknown-resource");
        unknown.resources = "not-a-resource";
        fails(unknown, List.of(), "resources");
        for (String key :
                List.of(
                        "max_attempts",
                        "min_request_interval_ms",
                        "request_timeout_ms",
                        "max_response_bytes")) {
            Settings s = new Settings("range-" + key);
            s.override = key;
            s.overrideValue = key.equals("min_request_interval_ms") ? -1 : 0;
            fails(s, List.of(), key);
        }
    }

    @Test
    void cancelsAnUnfinishedCatalogResponseWithoutPublishingOrRetryingIt() throws Exception {
        Settings s = new Settings("cancel");
        program(
                s.name,
                List.of(catalog("GetCountries", "{\"CountryIso\":\"IE\"}").put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> engine.executeJob(s, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
            running.get(30, TimeUnit.SECONDS);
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
    void restoresACommittedResourceBoundaryWithoutRefetchingThePreviousCatalog() throws Exception {
        Settings s = new Settings("resource-savepoint");
        s.resources = "countries,currencies";
        String first = "{\"CountryIso\":\"IE\"}", next = "{\"CurrencyIso\":\"EUR\"}";
        String id =
                saveBlocked(
                        s,
                        List.of(
                                catalog("GetCountries", first),
                                catalog("GetCurrencies", next).put("mode", "partial")));
        assertRows(s.name, List.of(expected("countries", "IE", first)));
        program("resource-restored", List.of(catalog("GetCurrencies", next)));
        success(engine.restoreJob(s, id));
        consumed("resource-restored", 1);
        assertRows(
                s.name,
                List.of(expected("countries", "IE", first), expected("currencies", "EUR", next)));
    }

    @Test
    void restoresAnInflightPromotionWindowWithInclusiveBoundsAndFullNativePayload()
            throws Exception {
        Settings s = new Settings("promotion-savepoint");
        s.resources = "promotions";
        String row = "{\"EndUtc\":\"2024-02-29T00:00:00Z\",\"Name\":\"first\"}";
        String id = saveBlocked(s, List.of(catalog("GetPromotions", row).put("mode", "partial")));
        assertRows(s.name, List.of());
        program("promotion-restored", List.of(catalog("GetPromotions", row)));
        success(engine.restoreJob(s, id));
        consumed("promotion-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected(
                                "promotions",
                                "1028fcdd89d2adc86e34d562bed251fdb765fd90eb817e80e4567012f81409f6",
                                row)));
    }

    @Test
    void restoresATerminalSavepointWithoutAnyAuthenticatedRequestOrDuplicateRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/dingconnect-terminal.conf";
        String row = "{\"CountryIso\":\"IE\"}";
        program(s.name, List.of(catalog("GetCountries", row)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> engine.executeJob(s, id));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> assertRows(s.name, List.of(expected("countries", "IE", row))));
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
        Future<Container.ExecResult> resumed = tasks.submit(() -> engine.restoreJob(s, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, List.of(expected("countries", "IE", row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void checksPartialPageFingerprintFrozenDefaultUpperAndZeroTrafficWithPackagedReaders()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "filtered-change",
                        "frozen")) {
            boolean promotions = mode.equals("filtered-change") || mode.equals("frozen");
            List<String> first = new ArrayList<>();
            for (int i = 0; i < 33; i++)
                first.add(
                        promotions
                                ? "{\"EndUtc\":\"2024-02-29T00:00:00Z\",\"Name\":\"row-"
                                        + i
                                        + "\",\"marker\":\"synthetic-response-record\"}"
                                : "{\"CountryIso\":\"C"
                                        + i
                                        + "\",\"marker\":\"synthetic-response-record\"}");
            if (promotions) first.add("{\"EndUtc\":\"2100-01-01T00:00:00Z\",\"Name\":\"outside\"}");
            List<String> second = new ArrayList<>(first);
            if (mode.equals("changed-prefix"))
                second.set(0, second.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                second.set(32, second.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("filtered-change"))
                second.set(33, second.get(33).replace("outside", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 0; i < 33; i++)
                    second.set(
                            i,
                            "{\"marker\":\"synthetic-response-record\",\"CountryIso\":\"C"
                                    + i
                                    + "\"}");
            String method = promotions ? "GetPromotions" : "GetCountries";
            program(
                    "probe-" + mode,
                    List.of(
                            catalog(method, first.toArray(new String[0])),
                            catalog(method, second.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed("probe-" + mode, 2);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static JsonNode expected(String resource, String id, String raw) throws IOException {
        JsonNode value = JSON.readTree(raw);
        ObjectNode result = JSON.createObjectNode().put("resource", resource).put("record_id", id);
        if (resource.equals("promotions"))
            result.put(
                    "end_utc",
                    OffsetDateTime.parse(value.path("EndUtc").textValue()).toInstant().toString());
        else result.putNull("end_utc");
        result.set("payload", value);
        return result;
    }

    private static ObjectNode get(String method, String response) {
        return JSON.createObjectNode().put("path", "/api/V1/" + method).put("response", response);
    }

    private static ObjectNode catalog(String method, String... rows) {
        return get(method, "{\"ResultCode\":1,\"Items\":[" + String.join(",", rows) + "]}");
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> engine.executeJob(s, id));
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
        return engine.executeJob(settings, jobId());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DingConnectPeer.SECRET), "client secret leaked");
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
                                DingConnectPeer.PASSWORD,
                                "-keypass",
                                DingConnectPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DingConnectPeer.PASSWORD.toCharArray());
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
     * Passes one complete source object without shell interpolation or persistent credentials.
     *
     * <p>The PEM is inline and source parallelism remains one even with an engine parallelism of
     * two.
     */
    private static final class Settings {
        final String name;
        String trust = DingConnectIT.trust,
                config = "/dingconnect.conf",
                resources = "countries",
                start = FIRST,
                end = LAST,
                endpoint = "https://" + DingConnectPeer.HOST,
                correlation,
                override;
        Object overrideValue;
        int interval = 0, timeout = 60000, attempts = 1, bytes = 16777216;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        ObjectNode sourceConfig() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_name", "DingConnect")
                            .put("parallelism", 1)
                            .put("plugin_output", "dingconnect_rows")
                            .put("token", DingConnectPeer.SECRET)
                            .put("endpoint", endpoint)
                            .put("trust_certificate", trust)
                            .put("min_request_interval_ms", interval)
                            .put("request_timeout_ms", timeout)
                            .put("max_attempts", attempts)
                            .put("max_response_bytes", bytes);
            if (start != null) source.put("start_date", start);
            if (end != null) source.put("end_date", end);
            if (correlation != null) source.put("correlation_id", correlation);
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
        private static final String PEER = "/tmp/dingconnect-peer";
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
            container.withExtraHost(DingConnectPeer.HOST, "127.0.0.1");
            container.withExtraHost("dingconnect-trap.invalid", "127.0.0.1");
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
                stage(container, DingConnectPeer.class);
                stage(container, DingConnectRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java DingConnect fixture", failure);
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
                    DingConnectPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult executeJob(Settings settings, String jobId)
                throws IOException, InterruptedException {
            return runJob(settings, jobId, false);
        }

        private Container.ExecResult restoreJob(Settings settings, String jobId)
                throws IOException, InterruptedException {
            return runJob(settings, jobId, true);
        }

        private Container.ExecResult runJob(Settings settings, String jobId, boolean restore)
                throws IOException, InterruptedException {
            Path template = ContainerUtil.getResourcesFile(settings.file()).toPath();
            // Jar discovery reads the resource on the host before starting the SeaTunnel CLI.
            String configText =
                    Files.readString(template)
                            .replace("DingConnect {}", "DingConnect " + settings.sourceConfig());
            Path config = Files.createTempFile(template.getParent(), "dingconnect-", ".conf");
            try {
                Files.writeString(config, configText);
                String resource = "/" + config.getFileName();
                String output = "api.output=" + settings.name;
                return restore
                        ? super.restoreJob(resource, jobId, output)
                        : super.executeJob(resource, jobId, output);
            } finally {
                Files.deleteIfExists(config);
            }
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/dingconnect.conf",
                    getConnectorModulePath(),
                    getConnectorNamePrefix(),
                    getConnectorType(),
                    SEATUNNEL_HOME);
            // Load the connector's matching OkHttp and Okio before the distribution libraries.
            return server.execInContainer(
                    "java",
                    "-cp",
                    PEER
                            + "/classes:"
                            + PEER
                            + "/libs/*:/tmp/seatunnel/connectors/*:"
                            + SEATUNNEL_HOME
                            + "starter/"
                            + getStartModuleName()
                            + ".jar:/tmp/seatunnel/lib/*",
                    DingConnectRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/dingconnect-" + name;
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
