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
package org.apache.seatunnel.e2e.connector.dolibarr;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrRecoveryProbe;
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
 * Verifies Dolibarr REST resources through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent fixtures validate each native request, response envelope, time window and session
 * parent alongside a transactional sink.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DolibarrIT extends TestSuiteBase {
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
        trust = identity("trusted", DolibarrPeer.HOST);
        wrongTrust = identity("untrusted", DolibarrPeer.HOST);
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

    private static final String ROOT = "/erp/demo/api/index.php";
    private static final long SINCE = 1704067200L;

    @Test
    void coversAllThirteenResourcesWithNativeExactOutputs() throws Exception {
        String product =
                "{\"id\":\"11\",\"date_modification\":"
                        + SINCE
                        + ",\"ref\":\"PRD\",\"stock_warehouse\":{\"1\":{\"real\":\"1.2000\"}},\"price\":\"20.1200\"}";
        String productOut = withField(product, "\"product_id\":\"11\"");
        String category =
                "{\"id\":21,\"date_modification\":"
                        + SINCE
                        + ",\"label\":\"库存 Ω\","
                        + "\"array_options\":{\"keep\":null,\"MAP_ID\":\"internal mapping\"}}";
        String categoryOut =
                "{\"id\":21,\"date_modification\":"
                        + SINCE
                        + ",\"label\":\"库存 Ω\","
                        + "\"array_options\":{\"keep\":null},\"category_id\":21}";
        String relation =
                "{\"id\":21,\"label\":\"discarded shape\",\"type\":0,\"fk_parent\":3,\"color\":null}";
        String relationOut =
                "{\"id\":21,\"fk_parent\":3,\"color\":null,\"category_id\":21,\"product_id\":\"11\"}";
        String customer =
                "{\"id\":31,\"date_modification\":"
                        + SINCE
                        + ",\"name\":\"customer\",\"client\":1}";
        String supplier =
                "{\"id\":32,\"date_modification\":\""
                        + SINCE
                        + "\",\"name\":\"supplier\",\"fournisseur\":1}";
        String invoice =
                "{\"id\":41,\"date_modification\":"
                        + SINCE
                        + ",\"socid\":31,\"lines\":[{\"id\":51}],"
                        + "\"total_ttc\":\"100.0500\"}";
        String invoiceOut =
                "{\"id\":41,\"date_modification\":"
                        + SINCE
                        + ",\"socid\":31,\"total_ttc\":\"100.0500\",\"invoice_id\":41,\"customer_id\":31}";
        String supplierInvoice =
                "{\"id\":42,\"tms\":" + SINCE + ",\"socid\":32,\"lines\":[{\"id\":52}]}";
        String supplierInvoiceOut =
                "{\"id\":42,\"tms\":"
                        + SINCE
                        + ",\"socid\":32,\"supp_invoice_id\":42,\"supplier_id\":32}";
        String line =
                "{\"id\":51,\"fk_facture\":41,\"fk_product\":11,\"pa_ht\":\"2.5000\","
                        + "\"subprice\":\"4.7500\",\"total_ttc\":123456789012345678.12345678900,\"libelle\":\"suppressed\"}";
        String lineOut =
                "{\"id\":51,\"pa_ht\":\"2.5000\",\"subprice\":\"4.7500\","
                        + "\"total_ttc\":123456789012345678.12345678900,\"invoice_id\":\"41\",\"product_id\":11,"
                        + "\"unit_buy_price\":\"2.5000\",\"unit_sell_price\":\"4.7500\","
                        + "\"total_sell_price\":123456789012345678.12345678900}";
        String supplierLine =
                "{\"id\":52,\"fk_facture_fourn\":42,\"fk_product\":\"11\","
                        + "\"pu_ttc\":\"4.2500\",\"total_ttc\":\"8.50\",\"parent_element\":\"internal\",\"ref\":\"filter\"}";
        String supplierLineOut =
                "{\"id\":52,\"fk_facture_fourn\":42,\"fk_product\":\"11\","
                        + "\"pu_ttc\":\"4.2500\",\"total_ttc\":\"8.50\",\"supp_invoice_id\":\"42\","
                        + "\"product_id\":\"11\",\"buy_unit_price\":\"4.2500\",\"total_buy_price\":\"8.50\"}";
        String payment =
                "{\"ref\":\"PAY-71\",\"date\":\"2025-01-03\",\"type\":\"VIR\",\"typeline\":\"payment\","
                        + "\"amount\":\"10.0500\",\"num\":null,\"fk_bank_line\":9007199254740993}";
        String user =
                "{\"id\":61,\"datem\":\"" + SINCE + "\",\"login\":\"reader\",\"lastname\":\"顾\"}";
        String profile = "{\"id\":0,\"name\":\"Company\",\"entity\":1,\"address\":null}";

        assertSearch(
                new Settings("products", "products"),
                List.of(get(products(0, 100), envelope(0, 100, 1, product))),
                project("11", null, SINCE, productOut));
        assertSearch(
                new Settings("categories", "product_categories"),
                List.of(get(paged("/categories", 0, 100) + "&type=product", array(category))),
                project("21", null, SINCE, categoryOut));
        assertSearch(
                new Settings("relations", "product_category_ids"),
                List.of(
                        get(products(0, 100), envelope(0, 100, 1, product)),
                        get(
                                "/products/11/categories?sortfield=s.rowid&sortorder=ASC",
                                array(relation))),
                project("21", "11", SINCE, relationOut));
        assertSearch(
                new Settings("customers", "customers"),
                List.of(
                        get(
                                paged("/thirdparties", 0, 100) + "&mode=1&pagination_data=true",
                                array(customer))),
                project("31", null, SINCE, withField(customer, "\"customer_id\":31")));
        assertSearch(
                new Settings("suppliers", "suppliers"),
                List.of(
                        get(
                                paged("/thirdparties", 0, 100) + "&mode=4&pagination_data=true",
                                array(supplier))),
                project("32", null, SINCE, withField(supplier, "\"supplier_id\":32")));
        assertSearch(
                new Settings("customer-invoices", "customer_invoices"),
                List.of(get(customerInvoices(0, 100), envelope(0, 100, 1, invoice))),
                project("41", null, SINCE, invoiceOut));
        assertSearch(
                new Settings("supplier-invoices", "supplier_invoices"),
                List.of(get(supplierInvoices(0, 100), envelope(0, 100, 1, supplierInvoice))),
                project("42", null, SINCE, supplierInvoiceOut));
        assertSearch(
                new Settings("customer-lines", "customer_invoice_lines"),
                List.of(
                        get(customerInvoices(0, 100), array(invoice)),
                        get("/invoices/41/lines", array(line))),
                project("51", "41", SINCE, lineOut));
        assertSearch(
                new Settings("supplier-lines", "supplier_invoice_lines"),
                List.of(
                        get(supplierInvoices(0, 100), array(supplierInvoice)),
                        get("/supplierinvoices/42/lines", array(supplierLine))),
                project("52", "42", SINCE, supplierLineOut));
        assertSearch(
                new Settings("customer-payments", "customer_invoice_payments"),
                List.of(
                        get(customerInvoices(0, 100), array(invoice)),
                        get("/invoices/41/payments", array(payment))),
                project("PAY-71", "41", SINCE, withField(payment, "\"invoice_id\":\"41\"")));
        assertSearch(
                new Settings("supplier-payments", "supplier_invoice_payments"),
                List.of(
                        get(supplierInvoices(0, 100), array(supplierInvoice)),
                        get("/supplierinvoices/42/payments", array(payment))),
                project("PAY-71", "42", SINCE, withField(payment, "\"supp_invoice_id\":\"42\"")));
        assertSearch(
                new Settings("users", "users"),
                List.of(get(paged("/users", 0, 100), array(user))),
                project("61", null, SINCE, withField(user, "\"user_id\":61")));
        assertSearch(
                new Settings("company", "company"),
                List.of(get("/setup/company", profile)),
                project("0", null, null, withField(profile, "\"company_id\":0")));
    }

    @Test
    void acceptsNativePageMetadataAndContinuesThroughShortOrEmptyPages() throws Exception {
        String a = product(101, SINCE), b = product(102, SINCE + 1);
        assertSearch(
                new Settings("native-page-metadata", "products"),
                List.of(
                        get(products(0, 100), envelope(0, 100, 3, a)),
                        get(products(1, 100), envelope(1, 100, 3)),
                        get(products(2, 100), envelope(2, 100, 3, b))),
                productRow(101, SINCE, a),
                productRow(102, SINCE + 1, b));
    }

    @Test
    void supportsOldBarePagesAndNativeZeroBasedOffsets() throws Exception {
        Settings s = new Settings("bare-pages", "products");
        s.size = 1;
        String a = product(120, SINCE);
        assertSearch(
                s,
                List.of(get(products(0, 1), array(a)), get(products(1, 1), "[]")),
                productRow(120, SINCE, a));
    }

    @Test
    void acceptsOnlyTheExactNativeEmptyCustomerOrSupplierStatusBody() throws Exception {
        String customers = paged("/thirdparties", 0, 100) + "&mode=1&pagination_data=true";
        String suppliers = paged("/thirdparties", 0, 100) + "&mode=4&pagination_data=true";
        assertSearch(
                new Settings("empty-customers", "customers"),
                List.of(
                        get(
                                        customers,
                                        "{\"error\":{\"code\":404,\"message\":\"Not Found: No customers found\"}}")
                                .put("status", 404)));
        assertSearch(
                new Settings("empty-suppliers", "suppliers"),
                List.of(
                        get(
                                        suppliers,
                                        "{\"error\":{\"code\":404,\"message\":\"Not Found: No suppliers found\"}}")
                                .put("status", 404)));
        fails(
                new Settings("wrong-mode-sentinel", "customers"),
                List.of(
                        get(
                                        customers,
                                        "{\"error\":{\"code\":404,\"message\":\"Not Found: No suppliers found\"}}")
                                .put("status", 404)),
                "HTTP 404");
        fails(
                new Settings("generic-not-found", "customers"),
                List.of(
                        get(
                                        customers,
                                        "{\"error\":{\"code\":404,\"message\":\"private-provider-message\"}}")
                                .put("status", 404)),
                "HTTP 404");
    }

    @Test
    void usesTheDeploymentPrefixAndNativeApiSuffixExactlyOnce() throws Exception {
        Settings s = new Settings("full-api-url", "company");
        s.url += "/api/index.php/";
        assertSearch(
                s,
                List.of(get("/setup/company", "{\"name\":\"没有标识\",\"country_id\":null}")),
                project(null, null, null, "{\"name\":\"没有标识\",\"country_id\":null}"));
    }

    @Test
    void appliesInclusiveModificationToParentsWithoutFilteringTheirChildrenByDate()
            throws Exception {
        Settings s = new Settings("old-parent-filter", "customer_invoice_payments");
        s.start = "2024-01-01T08:00:00+08:00";
        String old = invoice(41, SINCE - 1), exact = invoice(42, SINCE);
        String payment = "{\"ref\":\"PAY-OLD\",\"date\":\"2019-01-01\",\"amount\":\"3.400\"}";
        assertSearch(
                s,
                List.of(
                        get(customerInvoices(0, 100), array(old, exact)),
                        get("/invoices/42/payments", array(payment))),
                project("PAY-OLD", "42", SINCE, withField(payment, "\"invoice_id\":\"42\"")));

        Settings fractional = new Settings("fractional-bound", "products");
        fractional.start = "2024-01-01T00:00:00.001Z";
        String newer = product(52, SINCE + 1);
        assertSearch(
                fractional,
                List.of(get(products(0, 100), array(product(51, SINCE), newer))),
                productRow(52, SINCE + 1, newer));
    }

    @Test
    void usesNativeSupplierModificationFallbackAndPermitsFullScanNulls() throws Exception {
        Settings s = new Settings("supplier-fallback", "supplier_invoice_payments");
        s.start = "2024-01-01T00:00:00Z";
        String invoice = "{\"id\":41,\"tms\":null,\"date_modification\":" + SINCE + "}";
        String payment = "{\"ref\":null,\"amount\":\"5.50\"}";
        assertSearch(
                s,
                List.of(
                        get(supplierInvoices(0, 100), array(invoice)),
                        get("/supplierinvoices/41/payments", array(payment))),
                project(null, "41", SINCE, withField(payment, "\"supp_invoice_id\":\"41\"")));
        String nullable = "{\"id\":11,\"date_modification\":null}";
        assertSearch(
                new Settings("null-full-scan", "products"),
                List.of(get(products(0, 100), array(nullable))),
                project("11", null, null, withField(nullable, "\"product_id\":11")));
        Settings strict = new Settings("missing-time-filtered", "products");
        strict.start = "2024-01-01T00:00:00Z";
        fails(
                strict,
                List.of(get(products(0, 100), array(nullable))),
                "missing the modification time");
    }

    @Test
    void supportsSparseCategoryCollectionsAndKeepsConfirmedRelationships() throws Exception {
        String parent = product(10, SINCE);
        String path = "/products/10/categories?sortfield=s.rowid&sortorder=ASC";
        String sparse =
                "{\"1\":{\"id\":21,\"label\":\"first\"},\"3\":{\"id\":22,\"label\":\"second\"}}";
        assertSearch(
                new Settings("sparse-category", "product_category_ids"),
                List.of(get(products(0, 100), array(parent)), get(path, sparse)),
                project("21", "10", SINCE, "{\"id\":21,\"category_id\":21,\"product_id\":\"10\"}"),
                project("22", "10", SINCE, "{\"id\":22,\"category_id\":22,\"product_id\":\"10\"}"));
        fails(
                new Settings("bad-sparse-key", "product_category_ids"),
                List.of(
                        get(products(0, 100), array(parent)),
                        get(path, "{\"random\":{\"id\":21}}")),
                "invalid sparse index");
    }

    @Test
    void stripsOnlyKnownUserCredentialFieldsAndPreservesProviderRecord() throws Exception {
        String data =
                "{\"id\":11,\"datem\":"
                        + SINCE
                        + ",\"login\":\"user\",\"api_key\":\"sensitive-fixture\","
                        + "\"password_hash\":\"sensitive-fixture\",\"pass_indatabase_crypted\":\"sensitive-fixture\","
                        + "\"openid\":\"sensitive-fixture\",\"array_options\":{\"note\":\"keep\"}}";
        assertSearch(
                new Settings("safe-user", "users"),
                List.of(get(paged("/users", 0, 100), array(data))),
                project(
                        "11",
                        null,
                        SINCE,
                        "{\"id\":11,\"datem\":"
                                + SINCE
                                + ",\"login\":\"user\",\"array_options\":{\"note\":\"keep\"},\"user_id\":11}"));
    }

    @Test
    void rejectsCorruptRecordsWrongParentAndUnknownStatusesBeforeAnyPageOutput() throws Exception {
        fails(
                new Settings("malformed-time", "products"),
                List.of(
                        get(
                                products(0, 100),
                                array(product(1, SINCE), "{\"id\":2,\"date_modification\":1.25}"))),
                "invalid epoch-second modification time");
        fails(
                new Settings("wrong-page", "products"),
                List.of(get(products(0, 100), envelope(1, 100, 2, product(1, SINCE)))),
                "pagination metadata conflicts");
        fails(
                new Settings("wrong-parent", "customer_invoice_lines"),
                List.of(
                        get(customerInvoices(0, 100), array(invoice(10, SINCE))),
                        get(
                                "/invoices/10/lines",
                                array(
                                        "{\"id\":51,\"fk_facture\":10}",
                                        "{\"id\":52,\"fk_facture\":99}"))),
                "belongs to another invoice");
        fails(
                new Settings("company-error", "company"),
                List.of(
                        get(
                                "/setup/company",
                                "{\"error\":{\"message\":\"private-provider-message\"}}")),
                "must return a profile");
    }

    @Test
    void boundsCombinedInventoryAndChildPages() throws Exception {
        Settings limit = new Settings("budget", "customer_invoice_payments");
        limit.pages = 1;
        fails(
                limit,
                List.of(get(customerInvoices(0, 100), array(invoice(41, SINCE)))),
                "max_pages exhausted");
    }

    @Test
    void validatesUrlCredentialAndFilterOptionsBeforeAnyNetworkIo() throws Exception {
        for (String path :
                List.of(
                        "http://fixture.dolibarr.invalid:9443/erp/demo",
                        "https://fixture.dolibarr.invalid:9443/erp/../demo",
                        "https://user@fixture.dolibarr.invalid:9443/erp/demo",
                        "https://fixture.dolibarr.invalid:9443/erp/demo?token=unknown")) {
            Settings badUrl = new Settings("bad-url-" + Math.abs(path.hashCode()), "products");
            badUrl.url = path;
            fails(badUrl, List.of(), "api_url must be an HTTPS installation URL");
        }
        Settings token = new Settings("bad-key", "products");
        token.token = "has space";
        fails(token, List.of(), "token must be a nonblank visible");
        Settings date = new Settings("company-date", "company");
        date.start = "2024-01-01T00:00:00Z";
        fails(date, List.of(), "start_date is unavailable");
        Settings size = new Settings("bad-limit", "products");
        size.size = 1001;
        fails(size, List.of(), "page_size is outside");
    }

    @Test
    void retriesSafeGetsAndRedactsResponseBodiesOnPermanentFailure() throws Exception {
        Settings retry = new Settings("retry", "products");
        retry.attempts = 3;
        assertSearch(
                retry,
                List.of(
                        get(products(0, 100), "").put("status", 429).put("Retry-After", "1"),
                        get(products(0, 100), "").put("status", 503),
                        get(products(0, 100), "[]")));
        delayAtLeast(retry.name, 900);
        for (int status : List.of(401, 403, 404, 422)) {
            Settings s = new Settings("status-" + status, "products");
            s.attempts = 3;
            fails(
                    s,
                    List.of(
                            get(products(0, 100), "private-provider-message")
                                    .put("status", status)),
                    "HTTP " + status);
        }
    }

    @Test
    void rejectsTlsNameFailureAndRedirectBeforeCredentialForwarding() throws Exception {
        Settings s = new Settings("bad-anchor", "products");
        s.trust = wrongTrust;
        fails(s, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("bad-host", "products");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS or TLS exchange failed");
        selectIdentity("trusted");
        fails(
                new Settings("redirect", "products"),
                List.of(get(products(0, 100), "").put("mode", "redirect").put("status", 308)),
                "HTTP 308");
    }

    @Test
    void boundsCompressedResponsesAndRejectsInvalidJsonOrUtf8() throws Exception {
        String one = product(41, SINCE);
        assertSearch(
                new Settings("gzip", "products"),
                List.of(get(products(0, 100), array(one)).put("mode", "gzip")),
                productRow(41, SINCE, one));
        String huge = "{\"id\":1,\"description\":\"" + "a".repeat(2000) + "\"}";
        Settings expanded = new Settings("gzip-limit", "products");
        expanded.bytes = 1024;
        fails(
                expanded,
                List.of(get(products(0, 100), array(huge)).put("mode", "gzip")),
                "max_response_bytes");
        fails(
                new Settings("utf8", "products"),
                List.of(
                        get(products(0, 100), "")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "not valid UTF-8 JSON");
        fails(
                new Settings("dup-field", "products"),
                List.of(get(products(0, 100), "[{\"id\":1,\"id\":2}]")),
                "invalid JSON response");
    }

    @Test
    void closesStreamingReadsOnDeadlineAndRealCancellation() throws Exception {
        Settings deadline = new Settings("deadline", "products");
        deadline.request = 2000;
        deadline.operation = 3000;
        fails(
                deadline,
                List.of(get(products(0, 100), "[]").put("mode", "trickle")),
                "request deadline exceeded");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(deadline.name + ".disconnect"));

        Settings cancel = new Settings("cancel", "products");
        cancel.request = 180000;
        cancel.operation = 210000;
        program(cancel.name, List.of(get(products(0, 100), "[]").put("mode", "trickle")));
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
            try {
                engine.touch(cancel.name + ".release");
            } finally {
                if (!running.isDone()) {
                    engine.cancelJob(id);
                    running.cancel(true);
                }
            }
        }
    }

    @Test
    void resumesThePendingPageFromAnActualZetaSavepoint() throws Exception {
        Settings s = new Settings("page-save", "products");
        String a = product(41, SINCE), b = product(42, SINCE + 1);
        JsonNode first = productRow(41, SINCE, a);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                get(products(0, 100), envelope(0, 100, 2, a)),
                                get(products(1, 100), envelope(1, 100, 2, b))
                                        .put("mode", "partial")));
        assertRows(s.name, List.of(first));
        program("page-resume", List.of(get(products(1, 100), envelope(1, 100, 2, b))));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("page-resume", 1);
        assertRows(s.name, List.of(first, productRow(42, SINCE + 1, b)));
    }

    @Test
    void restoresActiveInvoiceInventoryAndPendingChildFromAnActualSavepoint() throws Exception {
        Settings s = new Settings("parent-save", "customer_invoice_payments");
        String a = "{\"ref\":\"PAY-1\",\"amount\":\"1.20\"}",
                b = "{\"ref\":\"PAY-2\",\"amount\":\"3.20\"}";
        ObjectNode parents =
                get(customerInvoices(0, 100), array(invoice(41, SINCE), invoice(42, SINCE)));
        JsonNode first = project("PAY-1", "41", SINCE, withField(a, "\"invoice_id\":\"41\""));
        String id =
                saveBlocked(
                        s,
                        List.of(
                                parents,
                                get("/invoices/41/payments", array(a)),
                                get("/invoices/42/payments", array(b)).put("mode", "partial")));
        assertRows(s.name, List.of(first));
        program("parent-resume", List.of(parents, get("/invoices/42/payments", array(b))));
        success(engine.restoreJob(s.file(), id, s.variables()));
        consumed("parent-resume", 2);
        assertRows(
                s.name,
                List.of(
                        first,
                        project("PAY-2", "42", SINCE, withField(b, "\"invoice_id\":\"42\""))));
    }

    @Test
    void restoresACompletedSourceWithoutAnyRestCalls() throws Exception {
        Settings s = new Settings("terminal", "products");
        String a = product(41, SINCE);
        List<JsonNode> wanted = List.of(productRow(41, SINCE, a));
        program(s.name, List.of(get(products(0, 100), array(a))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/dolibarr-terminal.conf", id, s.variables()));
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
                tasks.submit(() -> engine.restoreJob("/dolibarr-terminal.conf", id, s.variables()));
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
    void verifiesExactPackagedReplayAndRejectsChangedLeafOrAncestor() throws Exception {
        List<String> records = new ArrayList<>();
        for (int i = 0; i < 33; i++) {
            records.add(probeLine(i));
        }
        ObjectNode parent = get(customerInvoices(0, 40), array(invoice(41, SINCE)));
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-order",
                        "changed-suffix",
                        "changed-parent")) {
            List<String> replay = new ArrayList<>(records);
            if (mode.equals("changed-order")) {
                Collections.swap(replay, 0, 1);
            } else if (mode.equals("changed-prefix") || mode.equals("changed-suffix")) {
                int index = mode.equals("changed-prefix") ? 0 : 32;
                replay.set(index, replay.get(index).replace("record", "different"));
            }
            String name = "probe-" + mode;
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    parent,
                                    get(
                                            "/invoices/41/lines",
                                            array(records.toArray(new String[0])))));
            boolean changed = mode.equals("changed-parent");
            steps.add(
                    changed ? get(customerInvoices(0, 40), array(invoice(41, SINCE + 1))) : parent);
            if (!changed) {
                steps.add(get("/invoices/41/lines", array(replay.toArray(new String[0]))));
            }
            program(name, steps);
            success(engine.probe(mode));
            consumed(name, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static ObjectNode get(String target, String response) {
        return JSON.createObjectNode().put("target", ROOT + target).put("response", response);
    }

    private static String array(String... rows) {
        return "[" + String.join(",", rows) + "]";
    }

    private static String envelope(int page, int limit, int count, String... rows) {
        return "{\"data\":"
                + array(rows)
                + ",\"pagination\":{\"page\":"
                + page
                + ",\"limit\":"
                + limit
                + ",\"page_count\":"
                + count
                + ",\"total\":"
                + (count * limit)
                + "}}";
    }

    private static String paged(String path, int page, int size) {
        return path + "?sortfield=t.rowid&sortorder=ASC&limit=" + size + "&page=" + page;
    }

    private static String products(int page, int size) {
        return paged("/products", page, size) + "&mode=0&includestockdata=1&pagination_data=true";
    }

    private static String customerInvoices(int page, int size) {
        return paged("/invoices", page, size) + "&pagination_data=true&withLines=false";
    }

    private static String supplierInvoices(int page, int size) {
        return paged("/supplierinvoices", page, size) + "&pagination_data=true";
    }

    private static String product(int id, long time) {
        return "{\"id\":" + id + ",\"date_modification\":" + time + ",\"label\":\"fixture\"}";
    }

    private static String invoice(int id, long time) {
        return "{\"id\":" + id + ",\"date_modification\":" + time + ",\"socid\":31}";
    }

    private static String probeLine(int index) {
        return "{\"id\":"
                + (51 + index)
                + ",\"fk_facture\":41,\"desc\":\"record Ω\",\"total_ttc\":\"5.40\"}";
    }

    private static String withField(String row, String field) {
        return row.substring(0, row.length() - 1) + "," + field + "}";
    }

    private static ObjectNode productRow(int id, long time, String data) throws IOException {
        return project(Integer.toString(id), null, time, withField(data, "\"product_id\":" + id));
    }

    private static ObjectNode project(String id, String parent, Long timestamp, String raw)
            throws IOException {
        ObjectNode row = JSON.createObjectNode().put("entity_id", id).put("parent_id", parent);
        row.set("modified_at", JSON.readTree(String.valueOf(timestamp)));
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
        // Keep the partial response live across checkpoint observation and the savepoint CLI.
        s.request = 180000;
        s.operation = 210000;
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
        assertFalse(output.contains(DolibarrPeer.SECRET), "token leaked");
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
                                DolibarrPeer.PASSWORD,
                                "-keypass",
                                DolibarrPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DolibarrPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/dolibarr-peer/" + name + ".pem";
    }

    /**
     * Configures one self-hosted REST resource and a synthetic API key.
     *
     * <p>Fresh argument arrays keep source options separate from the shell and output path.
     */
    private static final class Settings {
        final String name, resource;
        String token = DolibarrPeer.SECRET, trust = DolibarrIT.trust;
        String url = "https://fixture.dolibarr.invalid:9443/erp/demo";
        int request = 60000, operation = 70000, attempts = 1, bytes = 8388608;
        int pages = 10000, size = 100;
        String start;

        Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        String file() {
            return start == null ? "/dolibarr.conf" : "/dolibarr-start.conf";
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.resource=" + resource,
                "api.token=" + token,
                "api.url=" + url,
                "api.certificate=" + trust,
                "api.read_timeout=" + request,
                "api.deadline=" + operation,
                "api.attempts=" + attempts,
                "api.bytes=" + bytes,
                "api.pages=" + pages,
                "api.size=" + size,
                "api.start=" + start
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/dolibarr-peer";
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
            container.withExtraHost(DolibarrPeer.HOST, "127.0.0.1");
            container.withExtraHost("dolibarr-trap.invalid", "127.0.0.1");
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
                stage(container, DolibarrPeer.class);
                stage(container, DolibarrRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Dolibarr fixture", failure);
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
                    DolibarrPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/dolibarr.conf",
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
                            + "/libs/*:/tmp/seatunnel/lib/*:"
                            + SEATUNNEL_HOME
                            + "starter/seatunnel-starter.jar:/tmp/seatunnel/connectors/*",
                    DolibarrRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/dolibarr-" + name;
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
