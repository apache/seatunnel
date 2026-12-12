/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.google.searchconsole;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.table.factory.Factory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

class GoogleSearchConsoleReportTest {
    static final ObjectMapper JSON = new ObjectMapper();

    static Map<String, Object> options() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("site", "https://www.example.com/");
        options.put("start_date", "2024-01-01");
        options.put("end_date", "2024-01-04");
        options.put("dimensions", Arrays.asList("date", "query"));
        options.put("data_state", "final");
        options.put("search_type", "web");
        options.put("window_days", 2);
        options.put("row_limit", 2);
        options.put("max_retries", 0);
        options.put("emulator_url", "http://localhost:12345");
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("date", "string");
        fields.put("query", "string");
        fields.put("clicks", "double");
        fields.put("impressions", "double");
        fields.put("ctr", "double");
        fields.put("position", "double");
        options.put("schema", Collections.singletonMap("fields", fields));
        return options;
    }

    static Map<String, Object> optionsWithoutDateDimension() {
        Map<String, Object> options = options();
        options.put("dimensions", Collections.singletonList("query"));
        options.put("window_days", 1);
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("query", "string");
        fields.put("clicks", "double");
        fields.put("impressions", "double");
        fields.put("ctr", "double");
        fields.put("position", "double");
        options.put("schema", Collections.singletonMap("fields", fields));
        return options;
    }

    static GoogleSearchConsoleConfig config() {
        return new GoogleSearchConsoleConfig(ReadonlyConfig.fromMap(options()));
    }

    /** Rows on the given date; each query adds one row with fixed fixture metrics. */
    static ObjectNode page(String date, String... queries) {
        ObjectNode page = JSON.createObjectNode();
        page.put("responseAggregationType", "byProperty");
        for (String query : queries) {
            ObjectNode row = page.withArray("rows").addObject();
            row.putArray("keys").add(date);
            row.withArray("keys").add(query);
            row.put("clicks", 10.0);
            row.put("impressions", 100.0);
            row.put("ctr", 0.1);
            row.put("position", 1.5);
        }
        return page;
    }

    static byte[] bytes(ObjectNode node) {
        return node.toString().getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void windowsAndDeterministicRequests() throws Exception {
        GoogleSearchConsoleConfig config = config();
        // 2024-01-01..04 grouped by date with window_days 2: two 2-day windows.
        List<GoogleSearchConsoleConfig.Window> windows = config.windows();
        Assertions.assertEquals(2, windows.size());
        Assertions.assertEquals("2024-01-01", windows.get(0).start);
        Assertions.assertEquals("2024-01-02", windows.get(0).end);
        Assertions.assertEquals("2024-01-03", windows.get(1).start);
        Assertions.assertEquals("2024-01-04", windows.get(1).end);
        GoogleSearchConsoleReport report = new GoogleSearchConsoleReport(config);
        ObjectNode request = (ObjectNode) JSON.readTree(report.request(windows.get(0), 2));
        Assertions.assertEquals("2024-01-01", request.path("startDate").asText());
        Assertions.assertEquals("2024-01-02", request.path("endDate").asText());
        Assertions.assertEquals(2, request.path("rowLimit").asInt());
        Assertions.assertEquals(2, request.path("startRow").asInt());
        Assertions.assertEquals("web", request.path("type").asText());
        Assertions.assertEquals("final", request.path("dataState").asText());
        Assertions.assertEquals("date", request.path("dimensions").get(0).asText());
        Assertions.assertEquals("query", request.path("dimensions").get(1).asText());
    }

    @Test
    void urlPrefixSiteIsPathEncoded() {
        Assertions.assertEquals("https%3A%2F%2Fwww.example.com%2F", config().getSitePath());
        Map<String, Object> domain = options();
        domain.put("site", "sc-domain:example.com");
        Assertions.assertEquals(
                "sc-domain%3Aexample.com",
                new GoogleSearchConsoleConfig(ReadonlyConfig.fromMap(domain)).getSitePath());
    }

    @Test
    void shortPageFinishesWindowAndFullPageContinues() throws Exception {
        GoogleSearchConsoleReport report = new GoogleSearchConsoleReport(config());
        // row_limit is 2: a full page continues, a short page finishes the window.
        Assertions.assertFalse(report.parse(bytes(page("2024-01-01", "a", "b")), 0).finished);
        Assertions.assertTrue(report.parse(bytes(page("2024-01-02", "c")), 2).finished);
        // Missing rows node reads as an empty page and finishes the window.
        Assertions.assertTrue(
                report.parse(
                                "{\"responseAggregationType\":\"byPage\"}"
                                        .getBytes(StandardCharsets.UTF_8),
                                0)
                        .finished);
    }

    @Test
    void oneRowWithoutDimensionsAndRejectsTwo() throws Exception {
        Map<String, Object> noDimensions = options();
        noDimensions.put("dimensions", Collections.emptyList());
        noDimensions.put("window_days", 1);
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("clicks", "double");
        fields.put("impressions", "double");
        fields.put("ctr", "double");
        fields.put("position", "double");
        noDimensions.put("schema", Collections.singletonMap("fields", fields));
        GoogleSearchConsoleConfig plain =
                new GoogleSearchConsoleConfig(ReadonlyConfig.fromMap(noDimensions));
        GoogleSearchConsoleReport report = new GoogleSearchConsoleReport(plain);
        Assertions.assertEquals(
                1,
                report.parse(
                                ("{\"rows\":[{\"keys\":[],\"clicks\":10.0,\"impressions\":100.0,\"ctr\":0.1,\"position\":1.5}],"
                                                + "\"responseAggregationType\":\"byProperty\"}")
                                        .getBytes(StandardCharsets.UTF_8),
                                0)
                        .rows
                        .size());
        assertBad(report, page("2024-01-01", "a", "b"), "at most one row");
    }

    @Test
    void rejectsMissingAndInvalidMetrics() {
        GoogleSearchConsoleReport report = new GoogleSearchConsoleReport(config());
        ObjectNode p = page("2024-01-01", "a");
        ((ObjectNode) p.withArray("rows").get(0)).remove("ctr");
        assertBad(report, p, "missing required metrics");
        p = page("2024-01-01", "a");
        ((ObjectNode) p.withArray("rows").get(0)).put("ctr", 1.5);
        assertBad(report, p, "ctr must be between 0 and 1");
        p = page("2024-01-01", "a");
        ((ObjectNode) p.withArray("rows").get(0)).put("position", -1.0);
        assertBad(report, p, "invalid or negative");
        // Jackson writes a stored NaN as the string "NaN", which would fail the
        // must-be-a-number check first; 1e400 is raw JSON that reads as Infinity.
        assertBadText(
                report,
                "{\"rows\":[{\"keys\":[\"2024-01-01\",\"a\"],\"clicks\":1e400,\"impressions\":100.0,\"ctr\":0.1,\"position\":1.5}],\"responseAggregationType\":\"byProperty\"}",
                "invalid or negative");
        p = page("2024-01-01", "a");
        ((ObjectNode) p.withArray("rows").get(0)).put("clicks", "text");
        assertBad(report, p, "must be a number");
    }

    @Test
    void rejectsOrderRegressionPerSortMode() throws Exception {
        // Grouped by date: a date going backwards must fail.
        GoogleSearchConsoleReport byDate = new GoogleSearchConsoleReport(config());
        byDate.parse(bytes(page("2024-01-01", "a")), 0);
        assertBad(byDate, page("2023-12-31", "b"), "date order regressed");
        // Not grouped by date: clicks going up must fail.
        GoogleSearchConsoleReport byClicks =
                new GoogleSearchConsoleReport(
                        new GoogleSearchConsoleConfig(
                                ReadonlyConfig.fromMap(optionsWithoutDateDimension())));
        ObjectNode high = JSON.createObjectNode();
        ObjectNode row = high.withArray("rows").addObject();
        row.putArray("keys").add("a");
        row.put("clicks", 10.0);
        row.put("impressions", 100.0);
        row.put("ctr", 0.1);
        row.put("position", 1.5);
        byClicks.parse(bytes(high), 0);
        ObjectNode higher = JSON.createObjectNode();
        high.putArray("rows").addObject();
        row = higher.withArray("rows").addObject();
        row.putArray("keys").add("b");
        row.put("clicks", 11.0);
        row.put("impressions", 100.0);
        row.put("ctr", 0.1);
        row.put("position", 1.5);
        assertBad(byClicks, higher, "clicks order regressed");
    }

    @Test
    void rejectsExtraRowsAndInvalidAggregationType() {
        GoogleSearchConsoleReport report = new GoogleSearchConsoleReport(config());
        assertBad(report, page("2024-01-01", "a", "b", "c"), "more rows than row_limit");
        ObjectNode p = page("2024-01-01", "a");
        p.put("responseAggregationType", "bySomething");
        assertBad(report, p, "invalid responseAggregationType");
    }

    @Test
    void rejectsInvalidJsonWithoutPayloadAndDuplicateFields() {
        for (String json : Arrays.asList("private-secret", "{\"rows\":[],\"rows\":[]}", "{} {}")) {
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () ->
                                    new GoogleSearchConsoleReport(config())
                                            .parse(json.getBytes(StandardCharsets.UTF_8), 0));
            Assertions.assertNull(error.getCause());
            Assertions.assertFalse(error.getMessage().contains("private-secret"));
        }
    }

    @Test
    void validatesOptionsBeforeIo() {
        invalid("site", "example.com", "site must be");
        invalid("site", "sc-domain:exa mple.com", "site must be");
        invalid("start_date", "today", "dates must be absolute");
        invalid("start_date", "2024-02-30", "valid calendar dates");
        invalid("end_date", "2023-12-31", "start_date must not follow");
        invalid(
                "dimensions",
                Arrays.asList("date", "query", "date"),
                "dimensions must contain unique names");
        invalid(
                "dimensions",
                Arrays.asList("date", "unknown"),
                "dimensions must contain unique names");
        invalid("search_type", "webMultimodal", "search_type must be one of");
        invalid("data_state", "hourly_all", "data_state must be one of");
        invalid("row_limit", 25001, "row_limit");
        invalid("max_report_rows", 0, "max_report_rows");
        invalid("max_response_bytes", 16777217, "max_response_bytes");
        invalid("max_retries", 6, "max_retries");
        invalid("request_timeout_ms", 99, "request_timeout_ms");
        invalid("emulator_url", "http://user:secret@localhost", "emulator_url");
        invalid("emulator_url", "https://www.googleapis.com", "emulator_url must be a non-Google");
        invalid("emulator_url", "http://www.google.com", "non-Google HTTP origin");
        invalid("service_account_key_file", "/not/read", "exactly one");
        invalid(
                "schema",
                Collections.singletonMap("fields", Collections.singletonMap("query", "string")),
                "schema fields must exactly match");
        Map<String, Object> withoutDate = optionsWithoutDateDimension();
        withoutDate.put("window_days", 2);
        IllegalArgumentException windowFailure =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> new GoogleSearchConsoleConfig(ReadonlyConfig.fromMap(withoutDate)));
        Assertions.assertTrue(
                windowFailure
                        .getMessage()
                        .contains("window_days above 1 requires the date dimension"),
                windowFailure.getMessage());
    }

    @Test
    void dateRangeAndWindowArithmetic() {
        // Without the date dimension windows collapse to one whole-range window.
        List<GoogleSearchConsoleConfig.Window> single =
                new GoogleSearchConsoleConfig(ReadonlyConfig.fromMap(optionsWithoutDateDimension()))
                        .windows();
        Assertions.assertEquals(1, single.size());
        Assertions.assertEquals("2024-01-01", single.get(0).start);
        Assertions.assertEquals("2024-01-04", single.get(0).end);
    }

    @Test
    void factorySpiOptionRuleAndSourceSerialization() throws Exception {
        GoogleSearchConsoleSourceFactory factory = new GoogleSearchConsoleSourceFactory();
        ConfigValidator.of(ReadonlyConfig.fromMap(options())).validate(factory.optionRule());
        Map<String, Object> missingAuth = options();
        missingAuth.remove("emulator_url");
        Assertions.assertThrows(
                Exception.class,
                () ->
                        ConfigValidator.of(ReadonlyConfig.fromMap(missingAuth))
                                .validate(factory.optionRule()));
        boolean found = false;
        for (Factory candidate : ServiceLoader.load(Factory.class)) {
            found |= candidate instanceof GoogleSearchConsoleSourceFactory;
        }
        Assertions.assertTrue(found);
        GoogleSearchConsoleSource source =
                new GoogleSearchConsoleSource(ReadonlyConfig.fromMap(options()));
        ByteArrayOutputStream serialized = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(serialized)) {
            out.writeObject(source);
        }
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(serialized.toByteArray()))) {
            GoogleSearchConsoleSource restored = (GoogleSearchConsoleSource) in.readObject();
            Assertions.assertEquals(
                    source.getProducedCatalogTables().get(0).getSeaTunnelRowType(),
                    restored.getProducedCatalogTables().get(0).getSeaTunnelRowType());
        }
    }

    private void invalid(String key, Object value, String message) {
        Map<String, Object> options = options();
        options.put(key, value);
        IllegalArgumentException failure =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> new GoogleSearchConsoleConfig(ReadonlyConfig.fromMap(options)));
        Assertions.assertTrue(failure.getMessage().contains(message), failure.getMessage());
    }

    private void assertBad(GoogleSearchConsoleReport report, ObjectNode response, String message) {
        IOException error =
                Assertions.assertThrows(IOException.class, () -> report.parse(bytes(response), 0));
        Assertions.assertTrue(error.getMessage().contains(message), error.getMessage());
        Assertions.assertNull(error.getCause());
        Assertions.assertFalse(error.getMessage().contains("private-report-detail"));
    }

    private void assertBadText(GoogleSearchConsoleReport report, String json, String message) {
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> report.parse(json.getBytes(StandardCharsets.UTF_8), 0));
        Assertions.assertTrue(error.getMessage().contains(message), error.getMessage());
        Assertions.assertNull(error.getCause());
    }
}
