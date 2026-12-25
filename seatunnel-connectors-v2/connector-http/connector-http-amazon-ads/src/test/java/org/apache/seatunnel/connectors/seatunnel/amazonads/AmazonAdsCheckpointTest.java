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
package org.apache.seatunnel.connectors.seatunnel.amazonads;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.cfg.JsonNodeFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Verifies elapsed cutoff recovery before assignment, role-specific calendar and region contracts,
 * and terminal reader completion without contacting an authorization endpoint.
 */
class AmazonAdsCheckpointTest {
    @Test
    @SuppressWarnings("unchecked")
    void preservesAnEarlyCoordinatorCheckpointWithoutSecrets() throws Exception {
        SourceSplitEnumerator.Context<AmazonAdsSplit> context =
                mock(SourceSplitEnumerator.Context.class);
        AmazonAdsSource initial =
                new AmazonAdsSource(config("NA", "fixture-client-secret-a", "fixture-refresh-a"));
        AmazonAdsSplit early = initial.createEnumerator(context).snapshotState(1);
        try (ByteArrayOutputStream output = new ByteArrayOutputStream();
                ObjectOutputStream serial = new ObjectOutputStream(output)) {
            serial.writeObject(early);
            serial.flush();
            String body = output.toString(StandardCharsets.ISO_8859_1);
            assertFalse(body.contains("fixture-client-secret-a"));
            assertFalse(body.contains("fixture-refresh-a"));
        }
        AmazonAdsSource rotated =
                new AmazonAdsSource(config("NA", "fixture-client-secret-b", "fixture-refresh-b"));
        when(context.registeredReaders()).thenReturn(Collections.singleton(0));
        SourceSplitEnumerator<AmazonAdsSplit, AmazonAdsSplit> restored =
                rotated.restoreEnumerator(context, early);
        restored.addSplitsBack(Collections.emptyList(), 0);
        restored.run();
        ArgumentCaptor<AmazonAdsSplit> split = ArgumentCaptor.forClass(AmazonAdsSplit.class);
        verify(context).assignSplit(eq(0), split.capture());
        assertEquals(early.cutoff, split.getValue().cutoff);
        assertEquals(0, split.getValue().profile);
        AmazonAdsSource foreign =
                new AmazonAdsSource(config("EU", "fixture-client-secret-b", "fixture-refresh-b"));
        assertThrows(
                IllegalArgumentException.class, () -> foreign.restoreEnumerator(context, early));
    }

    @Test
    @SuppressWarnings("unchecked")
    void marksACompletedRestoredReaderWithoutAuthorization() throws Exception {
        AmazonAdsConfig config =
                new AmazonAdsConfig(config("NA", "fixture-secret", "fixture-refresh"));
        AmazonAdsSplit terminal = config.startAt(Instant.parse("2026-11-28T00:00:00Z"));
        terminal.profileDigest = AmazonAdsRecord.hash("empty");
        terminal.finished = true;
        SourceReader.Context context = mock(SourceReader.Context.class);
        Collector<SeaTunnelRow> output = mock(Collector.class);
        try (AmazonAdsReader reader = new AmazonAdsReader(config, context)) {
            reader.open();
            reader.addSplits(Collections.singletonList(terminal));
            reader.pollNext(output);
            reader.pollNext(output);
            verify(context).signalNoMoreElement();
            verifyNoInteractions(output);
        }
    }

    @Test
    void separatesRegionalApiAndProfileAttributionCalendars() {
        AmazonAdsConfig north =
                new AmazonAdsConfig(config("NA", "fixture-secret", "fixture-refresh"));
        AmazonAdsConfig europe =
                new AmazonAdsConfig(config("EU", "fixture-secret", "fixture-refresh"));
        AmazonAdsConfig far =
                new AmazonAdsConfig(config("FE", "fixture-secret", "fixture-refresh"));
        assertEquals("advertising-api.amazon.com", north.api.host);
        assertEquals("advertising-api-eu.amazon.com", europe.api.host);
        assertEquals("advertising-api-fe.amazon.com", far.api.host);
        assertEquals("api.amazon.com", far.oauth.host);
        Instant utc = Instant.parse("2026-06-03T01:00:00Z");
        ObjectMapper json = new ObjectMapper();
        AmazonAdsPartition pacific =
                new AmazonAdsPartition(
                        north,
                        new AmazonAdsRecord(
                                "111",
                                json.createObjectNode().put("timezone", "Pacific/Pago_Pago")));
        AmazonAdsPartition japan =
                new AmazonAdsPartition(
                        north,
                        new AmazonAdsRecord(
                                "222", json.createObjectNode().put("timezone", "Asia/Tokyo")));
        assertEquals(
                LocalDate.parse("2026-06-02"),
                pacific.attribution(north, AmazonAdsResource.ATTRIBUTION_REPORT_PRODUCTS, utc).to);
        assertEquals(
                LocalDate.parse("2026-06-03"),
                japan.attribution(north, AmazonAdsResource.ATTRIBUTION_REPORT_PRODUCTS, utc).to);
        AmazonAdsPartition.Window report =
                AmazonAdsPartition.firstReport(
                        north,
                        AmazonAdsResource.SPONSORED_PRODUCTS_CAMPAIGNS_REPORT_STREAM,
                        utc,
                        null);
        assertEquals(LocalDate.parse("2026-05-30"), report.from);
        assertEquals(LocalDate.parse("2026-06-03"), report.to);
    }

    /**
     * Uses production page preparation, not a copied digest, to expose replacement collisions.
     *
     * <p>Breaking exact direct hashing aliases the compared identities and makes this case fail.
     */
    @Test
    void distinguishesAdmittedDirectContentAndDerivedIdentities() throws Exception {
        ObjectMapper json = new ObjectMapper();
        AmazonAdsConfig config = portfolioConfig();
        AmazonAdsTransport transport = mock(AmazonAdsTransport.class);
        when(transport.mapper()).thenReturn(json);
        JsonNode first = json.readTree("{\"keywordTargetList\":[{\"value\":\"\\uD800\"}]}");
        JsonNode second = json.readTree("{\"keywordTargetList\":[{\"value\":\"\\uD801\"}]}");
        when(transport.read(any(), any(), anyString(), anyString(), any(), anyLong()))
                .thenReturn(first, second);
        AmazonAdsRecord group =
                new AmazonAdsRecord("g", json.createObjectNode().put("campaignId", "c"));
        AmazonAdsDirect direct = new AmazonAdsDirect(config, transport);
        AmazonAdsDirect.Page a =
                direct.fetch(
                        AmazonAdsResource.SPONSORED_PRODUCT_AD_GROUP_SUGGESTED_KEYWORDS,
                        partition(config, json),
                        group,
                        Instant.now(),
                        new AmazonAdsSplit.Cursor(),
                        Long.MAX_VALUE);
        AmazonAdsDirect.Page b =
                direct.fetch(
                        AmazonAdsResource.SPONSORED_PRODUCT_AD_GROUP_SUGGESTED_KEYWORDS,
                        partition(config, json),
                        group,
                        Instant.now(),
                        new AmazonAdsSplit.Cursor(),
                        Long.MAX_VALUE);
        assertNotEquals(a.digest, b.digest);
        assertNotEquals(a.keys, b.keys);
        assertNotEquals(a.rows.get(0).id, b.rows.get(0).id);
        assertEquals('\uD800', a.rows.get(0).value.path("value").asText().charAt(0));
        assertEquals('\uD801', b.rows.get(0).value.path("value").asText().charAt(0));
    }

    /**
     * Cursor repeat detection follows native JSON body versus URL-query encoding.
     *
     * <p>A blanket hash replacement would wrongly change one of these two wire contracts.
     */
    @Test
    void retainsExactBodyTokensAndRejectsEqualQueryWireTokens() throws Exception {
        ObjectMapper json = new ObjectMapper();
        AmazonAdsConfig config = portfolioConfig();
        AmazonAdsTransport transport = mock(AmazonAdsTransport.class);
        when(transport.mapper()).thenReturn(json);
        List<String> sent = new ArrayList<>();
        Map<AmazonAdsResource, Integer> calls = new HashMap<>();
        when(transport.read(any(), any(), anyString(), anyString(), any(), anyLong()))
                .thenAnswer(
                        call -> {
                            AmazonAdsResource resource = call.getArgument(0);
                            int page = calls.merge(resource, 1, Integer::sum);
                            ObjectNode body = call.getArgument(4);
                            sent.add(
                                    body == null
                                            ? call.getArgument(2)
                                            : new String(
                                                    json.writeValueAsBytes(body),
                                                    StandardCharsets.UTF_8));
                            String array =
                                    resource.kind == AmazonAdsResource.Kind.QUERY_TOKEN
                                            ? "budgetRulesForAdvertiserResponse"
                                            : resource.kind == AmazonAdsResource.Kind.ATTRIBUTION
                                                    ? "reports"
                                                    : "portfolios";
                            String key =
                                    resource.kind == AmazonAdsResource.Kind.QUERY_TOKEN
                                            ? "ruleId"
                                            : "portfolioId";
                            return json.createObjectNode()
                                    .put(
                                            resource.kind == AmazonAdsResource.Kind.ATTRIBUTION
                                                    ? "cursorId"
                                                    : "nextToken",
                                            page == 1 ? "\uD800" : "\uD801")
                                    .set(
                                            array,
                                            json.createArrayNode()
                                                    .add(
                                                            json.createObjectNode()
                                                                    .put(key, "k-" + page)));
                        });
        AmazonAdsDirect direct = new AmazonAdsDirect(config, transport);
        for (AmazonAdsResource resource :
                List.of(
                        AmazonAdsResource.PORTFOLIOS,
                        AmazonAdsResource.ATTRIBUTION_REPORT_PRODUCTS)) {
            AmazonAdsSplit.Cursor body = new AmazonAdsSplit.Cursor();
            AmazonAdsDirect.Page first =
                    direct.fetch(
                            resource,
                            partition(config, json),
                            null,
                            Instant.now(),
                            body,
                            Long.MAX_VALUE);
            assertEquals("\uD800", first.next);
            // History must come from production advance. A manually seeded expected digest would
            // conceal a regression of the actual BODY/ATTRIBUTION history to replacement UTF-8.
            body.advance(resource, first);
            AmazonAdsDirect.Page next =
                    direct.fetch(
                            resource,
                            partition(config, json),
                            null,
                            Instant.now(),
                            body,
                            Long.MAX_VALUE);
            assertEquals("\uD801", next.next);
            assertEquals(
                    "\uD800",
                    json.readTree(sent.get(sent.size() - 1))
                            .path(
                                    resource.kind == AmazonAdsResource.Kind.ATTRIBUTION
                                            ? "cursorId"
                                            : "nextToken")
                            .asText());
            body.advance(resource, next);
            AmazonAdsResource.Failure repeat =
                    assertThrows(
                            AmazonAdsResource.Failure.class,
                            () ->
                                    direct.fetch(
                                            resource,
                                            partition(config, json),
                                            null,
                                            Instant.now(),
                                            body,
                                            Long.MAX_VALUE));
            assertTrue(repeat.getMessage().contains("continuation repeats or exceeds max_pages"));
        }
        AmazonAdsResource queryResource = AmazonAdsResource.SPONSORED_DISPLAY_BUDGET_RULES;
        AmazonAdsSplit.Cursor query = new AmazonAdsSplit.Cursor();
        AmazonAdsDirect.Page first =
                direct.fetch(
                        queryResource,
                        partition(config, json),
                        null,
                        Instant.now(),
                        query,
                        Long.MAX_VALUE);
        assertEquals("\uD800", first.next);
        query.advance(queryResource, first);
        AmazonAdsResource.Failure equivalent =
                assertThrows(
                        AmazonAdsResource.Failure.class,
                        () ->
                                direct.fetch(
                                        queryResource,
                                        partition(config, json),
                                        null,
                                        Instant.now(),
                                        query,
                                        Long.MAX_VALUE));
        assertTrue(equivalent.getMessage().contains("continuation repeats or exceeds max_pages"));
        assertTrue(sent.get(sent.size() - 1).endsWith("nextToken=%3F"));
    }

    /**
     * An actual reader snapshots one accepted row, refetches its page and verifies the full tail.
     */
    @Test
    @SuppressWarnings("unchecked")
    void restoresExactlyOneAcceptedRowAndRejectsChangedAdmittedTail() throws Exception {
        AmazonAdsConfig config = portfolioConfig();
        ObjectMapper json = new ObjectMapper();
        JsonNode[] content = {
            json.readTree(
                    "{\"portfolios\":[{\"portfolioId\":\"a\"},"
                            + "{\"portfolioId\":\"b\",\"value\":\"\\uD800\"},{\"portfolioId\":\"c\"}]}")
        };
        SourceReader.Context context = mock(SourceReader.Context.class);
        List<String> ids = new ArrayList<>();
        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());
        doAnswer(
                        call -> {
                            SeaTunnelRow row = call.getArgument(0);
                            ids.add((String) row.getField(1));
                            return null;
                        })
                .when(collector)
                .collect(any(SeaTunnelRow.class));
        try (MockedConstruction<AmazonAdsTransport> transports =
                mockConstruction(
                        AmazonAdsTransport.class,
                        (transport, construction) -> {
                            when(transport.mapper()).thenReturn(json);
                            when(transport.remaining(any(), anyLong())).thenCallRealMethod();
                            when(transport.read(
                                            any(),
                                            any(),
                                            anyString(),
                                            anyString(),
                                            any(),
                                            anyLong()))
                                    .thenAnswer(
                                            call ->
                                                    call.getArgument(0)
                                                                    == AmazonAdsResource.PROFILES
                                                            ? json.createArrayNode()
                                                                    .add(
                                                                            json.createObjectNode()
                                                                                    .put(
                                                                                            "profileId",
                                                                                            "111")
                                                                                    .put(
                                                                                            "timezone",
                                                                                            "UTC"))
                                                            : content[0]);
                        })) {
            AmazonAdsSplit saved;
            try (AmazonAdsReader reader = new AmazonAdsReader(config, context)) {
                reader.open();
                reader.addSplits(Collections.singletonList(config.startAt(Instant.now())));
                pollRows(reader, collector, ids, 1);
                assertEquals(Collections.singletonList("a"), ids);
                saved = reader.snapshotState(1).get(0);
                assertEquals(1, saved.page.row);
                assertTrue(saved.page.digest != null);
            }
            DefaultSerializer<AmazonAdsSplit> serializer = new DefaultSerializer<>();
            saved = serializer.deserialize(serializer.serialize(saved));
            ids.clear();
            try (AmazonAdsReader reader = new AmazonAdsReader(config, context)) {
                reader.open();
                reader.addSplits(Collections.singletonList(saved));
                pollRows(reader, collector, ids, 2);
                assertEquals(Arrays.asList("b", "c"), ids);
            }
            content[0] =
                    json.readTree(
                            "{\"portfolios\":[{\"portfolioId\":\"a\"},"
                                    + "{\"portfolioId\":\"b\",\"value\":\"\\uD801\"},{\"portfolioId\":\"c\"}]}");
            ids.clear();
            try (AmazonAdsReader reader = new AmazonAdsReader(config, context)) {
                reader.open();
                reader.addSplits(Collections.singletonList(saved));
                AmazonAdsResource.Failure failure =
                        assertThrows(
                                AmazonAdsResource.Failure.class,
                                () -> pollRows(reader, collector, ids, 1));
                assertTrue(failure.getMessage().contains("saved page changed"));
                assertEquals(Collections.emptyList(), ids);
            }
        }
    }

    /**
     * Native report decoding preserves complete long names, BOM encodings and precise values. This
     * is compatibility coverage, not a heap/cache-size experiment.
     */
    @Test
    void preservesNativeReportEncodingAndRejectsMalformedUtf8() throws Exception {
        AmazonAdsConfig config = portfolioConfig();
        ObjectMapper json =
                new ObjectMapper(
                                new JsonFactory()
                                        .disable(JsonFactory.Feature.INTERN_FIELD_NAMES)
                                        .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION))
                        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                        .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
                        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                        .configure(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES, false);
        String key = "unknown-" + "x".repeat(4096);
        String document =
                "[{\""
                        + key
                        + "\":null,\"value\":\"café 雪\","
                        + "\"large\":123456789012345678901234567890,"
                        + "\"amount\":987654321.1234567890123456789}]";
        ByteArrayOutputStream bom = new ByteArrayOutputStream();
        bom.write(new byte[] {(byte) 0xef, (byte) 0xbb, (byte) 0xbf});
        bom.write(document.getBytes(StandardCharsets.UTF_8));
        byte[] first = null;
        for (byte[] encoded :
                Arrays.asList(
                        document.getBytes(StandardCharsets.UTF_8),
                        bom.toByteArray(),
                        document.getBytes(StandardCharsets.UTF_16))) {
            try (AmazonAdsReportSpool spool = spool(config, json, encoded)) {
                assertEquals(1, spool.rows);
                spool.seek(0);
                byte[] row = spool.nextRow();
                JsonNode value = json.readTree(row);
                assertTrue(value.has(key));
                assertTrue(value.get(key).isNull());
                assertEquals("café 雪", value.path("value").asText());
                assertEquals("123456789012345678901234567890", value.path("large").asText());
                assertEquals("987654321.1234567890123456789", value.path("amount").asText());
                if (first == null) {
                    first = row;
                } else {
                    assertArrayEquals(first, row);
                }
            }
        }
        assertThrows(
                IOException.class,
                () ->
                        spool(
                                config,
                                json,
                                new byte[] {
                                    '[',
                                    '{',
                                    '"',
                                    'x',
                                    '"',
                                    ':',
                                    '"',
                                    (byte) 0xc3,
                                    '(',
                                    '"',
                                    '}',
                                    ']'
                                }));
    }

    private static AmazonAdsReportSpool spool(
            AmazonAdsConfig config, ObjectMapper json, byte[] encoded) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(bytes)) {
            gzip.write(encoded);
        }
        return AmazonAdsReportSpool.read(
                config,
                AmazonAdsResource.SPONSORED_PRODUCTS_CAMPAIGNS_REPORT_STREAM,
                new AmazonAdsPartition.Window(
                        LocalDate.parse("2026-01-01"), LocalDate.parse("2026-01-01")),
                "111",
                json,
                new ByteArrayInputStream(bytes.toByteArray()),
                null,
                () -> Long.MAX_VALUE);
    }

    private static AmazonAdsConfig portfolioConfig() {
        return new AmazonAdsConfig(
                ReadonlyConfig.fromMap(
                        Map.of(
                                "client_id",
                                "fixture-client",
                                "client_secret",
                                "fixture-secret",
                                "refresh_token",
                                "fixture-refresh",
                                "resources",
                                Collections.singletonList("portfolios"))));
    }

    private static AmazonAdsPartition partition(AmazonAdsConfig config, ObjectMapper json) {
        return new AmazonAdsPartition(
                config, new AmazonAdsRecord("111", json.createObjectNode().put("timezone", "UTC")));
    }

    private static void pollRows(
            AmazonAdsReader reader, Collector<SeaTunnelRow> collector, List<String> rows, int count)
            throws Exception {
        for (int attempt = 0; attempt < 1000 && rows.size() < count; attempt++) {
            reader.pollNext(collector);
        }
        assertEquals(count, rows.size());
    }

    private static ReadonlyConfig config(String region, String secret, String token) {
        return ReadonlyConfig.fromMap(
                Map.of(
                        "client_id", "fixture-client",
                        "client_secret", secret,
                        "refresh_token", token,
                        "region", region,
                        "resources", Collections.singletonList("profiles")));
    }
}
