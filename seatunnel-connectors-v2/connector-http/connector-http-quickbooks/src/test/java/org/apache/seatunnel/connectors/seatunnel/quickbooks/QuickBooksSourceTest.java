/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.quickbooks;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class QuickBooksSourceTest {
    private final SingleSplitReaderContext context = Mockito.mock(SingleSplitReaderContext.class);
    private final List<SeaTunnelRow> rows = new ArrayList<>();
    private final Collector<SeaTunnelRow> output =
            new Collector<SeaTunnelRow>() {
                @Override
                public void collect(SeaTunnelRow record) {
                    rows.add(record);
                }

                @Override
                public Object getCheckpointLock() {
                    return this;
                }
            };

    private Map<String, Object> options() {
        Map<String, Object> map = new HashMap<>();
        map.put("realm_id", "123");
        map.put("token", "test-token");
        map.put("base_url", "https://sandbox-quickbooks.api.intuit.com");
        map.put("page_size", 2);
        map.put("retry", 0);
        return map;
    }

    private QuickBooksSource source(MockWebServer server, int retry) {
        Map<String, Object> config = options();
        config.put("allow_insecure_http", true);
        config.put("base_url", "http://localhost:" + server.getPort());
        config.put("retry", retry);
        return new QuickBooksSource(ReadonlyConfig.fromMap(config));
    }

    private QuickBooksSource read(MockWebServer server, int retry) throws Exception {
        QuickBooksSource source = source(server, retry);
        AbstractSingleSplitReader<SeaTunnelRow> reader = source.createReader(context);
        reader.open();
        try {
            reader.pollNext(output);
            reader.pollNext(output);
        } finally {
            reader.close();
        }
        return source;
    }

    private MockResponse page(String response) {
        return new MockResponse().setBody("{\"QueryResponse\":" + response + "}");
    }

    @Test
    void pagesAndMapsInvoices() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(
                    page(
                            "{\"startPosition\":1,\"Invoice\":[{\"Id\":\"01\",\"DocNumber\":\"A1\",\"CustomerRef\":{\"value\":\"7\"},\"CurrencyRef\":{\"value\":\"USD\"},\"TxnDate\":\"2024-02-29\",\"DueDate\":\"2024-03-04\",\"TotalAmt\":1234567890123456.123456,\"Balance\":0},{\"Id\":\"2\",\"DueDate\":null}]}"));
            server.enqueue(
                    page("{\"startPosition\":3,\"maxResults\":1,\"Invoice\":[{\"Id\":\"3\"}]}"));
            server.start();
            QuickBooksSource source = read(server, 0);
            Assertions.assertEquals(2, server.getRequestCount());
            for (int pos : new int[] {1, 3}) {
                RecordedRequest r = server.takeRequest();
                Assertions.assertEquals("GET", r.getMethod());
                Assertions.assertEquals("Bearer test-token", r.getHeader("Authorization"));
                Assertions.assertEquals("application/json", r.getHeader("Accept"));
                Assertions.assertEquals("/v3/company/123/query", r.getRequestUrl().encodedPath());
                Assertions.assertEquals(
                        "SELECT * FROM Invoice ORDERBY TxnDate ASC, Id ASC STARTPOSITION "
                                + pos
                                + " MAXRESULTS 2",
                        r.getRequestUrl().queryParameter("query"));
            }
            Assertions.assertEquals(3, rows.size());
            Assertions.assertEquals(
                    source.getProducedCatalogTables().get(0).getTablePath().toString(),
                    rows.get(0).getTableId());
            Assertions.assertArrayEquals(
                    new Object[] {
                        "01",
                        "A1",
                        "7",
                        "USD",
                        LocalDate.of(2024, 2, 29),
                        LocalDate.of(2024, 3, 4),
                        new BigDecimal("1234567890123456.123456"),
                        new BigDecimal("0.000000")
                    },
                    rows.get(0).getFields());
            Assertions.assertArrayEquals(
                    new Object[] {"2", null, null, null, null, null, null, null},
                    rows.get(1).getFields());
            Assertions.assertEquals("3", rows.get(2).getField(0));
            Mockito.verify(context).signalNoMoreElement();
        }
    }

    @Test
    void exactMultipleEndsOnMissingInvoice() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(page("{\"Invoice\":[{\"Id\":\"1\"},{\"Id\":\"2\"}]}"));
            server.enqueue(page("{}"));
            server.start();
            read(server, 0);
            Assertions.assertEquals(2, rows.size());
            Assertions.assertEquals(2, server.getRequestCount());
            Mockito.verify(context).signalNoMoreElement();
        }
    }

    @Test
    void retriesSamePage() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(429));
            server.enqueue(page("{\"Invoice\":[]}"));
            server.start();
            read(server, 1);
            Assertions.assertTrue(rows.isEmpty());
            Assertions.assertEquals(2, server.getRequestCount());
            Assertions.assertEquals(server.takeRequest().getPath(), server.takeRequest().getPath());
        }
    }

    @Test
    void failsWithoutLeakingResponse() throws Exception {
        for (int code : new int[] {401, 403, 500, 302}) {
            try (MockWebServer server = new MockWebServer()) {
                server.enqueue(
                        new MockResponse()
                                .setResponseCode(code)
                                .setBody("private")
                                .setHeader("Location", "/other"));
                server.enqueue(page("{}"));
                server.start();
                IOException error =
                        Assertions.assertThrows(
                                IOException.class, () -> read(server, code == 500 ? 0 : 1));
                Assertions.assertTrue(error.getMessage().contains("HTTP " + code));
                Assertions.assertFalse(error.getMessage().contains("private"));
                Assertions.assertFalse(error.getMessage().contains("test-token"));
                if (code == 401) {
                    Assertions.assertTrue(error.getMessage().contains("renew"));
                    Assertions.assertTrue(error.getMessage().contains("restart"));
                }
                Assertions.assertEquals(1, server.getRequestCount());
            }
        }
        Mockito.verify(context, Mockito.never()).signalNoMoreElement();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{}",
                "{\"QueryResponse\":{}} {}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\",\"TotalAmt\":1e32}]}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\",\"Balance\":\"0.2\"}]}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\",\"CurrencyRef\":[]}]}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\"},{\"Id\":\"2\"},{\"Id\":\"3\"}]}}",
                "{",
                "{\"Fault\":{},\"QueryResponse\":{}}",
                "{\"QueryResponse\":null}",
                "{\"QueryResponse\":{\"Invoice\":{}}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\"},{\"Id\":\" \"}]}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\"},{\"Id\":\"\\u3000\"}]}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\"},{\"Id\":\"\\u00A0\"}]}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\"},{\"Id\":\"\\u2003\\u00A0 \"}]}}",
                "{\"QueryResponse\":{\"Invoice\":[{}]}}",
                "{\"QueryResponse\":{\"startPosition\":3,\"Invoice\":[]}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\",\"TotalAmt\":0.1234567}]}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\",\"TxnDate\":\"bad\"}]}}",
                "{\"QueryResponse\":{\"startPosition\":1.5,\"Invoice\":[]}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\",\"CustomerRef\":42}]}}",
                "{\"QueryResponse\":{\"startPosition\":1,\"maxResults\":2,\"Invoice\":[{\"Id\":\"1\"}]}}",
                "{\"QueryResponse\":{\"Invoice\":[{\"Id\":\"1\"},{\"Id\":\"2\",\"TxnDate\":\"2025-02-29\"}]}}",
                "{\"QueryResponse\":{\"startPosition\":1}}",
                "{\"QueryResponse\":{\"Invoice\":null}}",
                "{\"QueryResponse\":[]}",
                "{\"QueryResponse\":\"\"}"
            })
    void rejectsInvalidResponsesBeforeEmittingRows(String body) throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setBody(body));
            server.enqueue(page("{}"));
            server.start();
            Assertions.assertThrows(IOException.class, () -> read(server, 0));
            Assertions.assertEquals(1, server.getRequestCount());
            Assertions.assertTrue(rows.isEmpty());
            Mockito.verify(context, Mockito.never()).signalNoMoreElement();
        }
    }

    @Test
    void validatesOptionsAndMode() {
        QuickBooksSource source = new QuickBooksSource(ReadonlyConfig.fromMap(options()));
        Assertions.assertEquals("QuickBooks", new QuickBooksSourceFactory().factoryIdentifier());
        Assertions.assertEquals(Boundedness.BOUNDED, source.getBoundedness());
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> source.setJobContext(new JobContext().setJobMode(JobMode.STREAMING)));
        for (Object[] pair :
                new Object[][] {
                    {"realm_id", "1/2"},
                    {"token", " "},
                    {"token", "a\rb"},
                    {"base_url", "https://example.org"},
                    {"base_url", "http://localhost:8090"},
                    {"page_size", 0},
                    {"page_size", 1001},
                    {"retry", -1},
                    {"retry", 11}
                }) {
            Map<String, Object> map = options();
            map.put((String) pair[0], pair[1]);
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> new QuickBooksSource(ReadonlyConfig.fromMap(map)));
        }
    }

    @Test
    void retriesSecondPageWithoutReplayingFirst() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(page("{\"Invoice\":[{\"Id\":\"1\"},{\"Id\":\"2\"}]}"));
            server.enqueue(new MockResponse().setResponseCode(503));
            server.enqueue(
                    page("{\"startPosition\":3,\"maxResults\":1,\"Invoice\":[{\"Id\":\"3\"}]}"));
            server.start();
            read(server, 1);
            Assertions.assertEquals(3, rows.size());
            Assertions.assertEquals("3", rows.get(2).getField(0));
            Assertions.assertEquals(3, server.getRequestCount());
            server.takeRequest();
            RecordedRequest failed = server.takeRequest();
            Assertions.assertTrue(
                    failed.getRequestUrl().queryParameter("query").contains("STARTPOSITION 3 "));
            Assertions.assertEquals(failed.getPath(), server.takeRequest().getPath());
            Mockito.verify(context).signalNoMoreElement();
        }
    }

    @Test
    void stopsWhenRateLimitRetriesAreExhausted() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(429));
            server.enqueue(new MockResponse().setResponseCode(429));
            server.enqueue(page("{}"));
            server.start();
            IOException ex = Assertions.assertThrows(IOException.class, () -> read(server, 1));
            Assertions.assertTrue(ex.getMessage().contains("HTTP 429"));
            Assertions.assertEquals(2, server.getRequestCount());
            Mockito.verify(context, Mockito.never()).signalNoMoreElement();
        }
    }

    @Test
    void deletionBeforeOffsetCanSkipAnInvoiceUntilReplay() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(page("{\"Invoice\":[{\"Id\":\"1\"},{\"Id\":\"2\"}]}"));
            // After 1 is deleted, position 3 in [2, 3, 4] is 4.
            server.enqueue(page("{\"startPosition\":3,\"Invoice\":[{\"Id\":\"4\"}]}"));
            server.enqueue(
                    page("{\"startPosition\":1,\"Invoice\":[{\"Id\":\"2\"},{\"Id\":\"3\"}]}"));
            server.enqueue(page("{\"startPosition\":3,\"Invoice\":[{\"Id\":\"4\"}]}"));
            server.start();
            read(server, 0);
            Assertions.assertEquals(3, rows.size());
            Assertions.assertEquals("4", rows.get(2).getField(0));
            rows.clear();
            read(server, 0);
            Assertions.assertEquals(3, rows.size());
            Assertions.assertEquals("2", rows.get(0).getField(0));
            Assertions.assertEquals("3", rows.get(1).getField(0));
            Assertions.assertEquals("4", rows.get(2).getField(0));
        }
    }

    @Test
    void insertionBeforeOffsetCanRepeatAnInvoice() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(page("{\"Invoice\":[{\"Id\":\"2\"},{\"Id\":\"3\"}]}"));
            // Inserting 1 before the first page shifts 3 to position 3.
            server.enqueue(page("{\"startPosition\":3,\"Invoice\":[{\"Id\":\"3\"}]}"));
            server.start();
            read(server, 0);
            Assertions.assertEquals(3, rows.size());
            Assertions.assertEquals("3", rows.get(1).getField(0));
            Assertions.assertEquals("3", rows.get(2).getField(0));
        }
    }

    @Test
    void recoveryRestartsAtFirstInvoiceAfterExpiredToken() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            MockResponse first = page("{\"Invoice\":[{\"Id\":\"1\"},{\"Id\":\"2\"}]}");
            server.enqueue(first);
            server.enqueue(new MockResponse().setResponseCode(401));
            server.enqueue(first);
            server.enqueue(page("{}"));
            server.start();
            QuickBooksSource source = source(server, 1);
            try (AbstractSingleSplitReader<SeaTunnelRow> reader = source.createReader(context);
                    AbstractSingleSplitReader<SeaTunnelRow> restored =
                            source.createReader(context)) {
                reader.open();
                Assertions.assertThrows(IOException.class, () -> reader.pollNext(output));
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
                Assertions.assertEquals(2, rows.size());
                rows.clear();
                restored.addSplits(reader.snapshotState(1L));
                restored.open();
                restored.pollNext(output);
                Assertions.assertEquals(2, rows.size());
                Assertions.assertEquals("1", rows.get(0).getField(0));
                Assertions.assertEquals(4, server.getRequestCount());
                String original = server.takeRequest().getPath();
                server.takeRequest();
                Assertions.assertEquals(original, server.takeRequest().getPath());
                Mockito.verify(context).signalNoMoreElement();
            }
        }
    }

    @Test
    void preservesDecimalBoundariesAndNullReferences() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            String max = "99999999999999999999999999999999.999999";
            server.enqueue(
                    page(
                            "{\"Invoice\":[{\"Id\":\"1\",\"CustomerRef\":null,\"TotalAmt\":"
                                    + max
                                    + ",\"Balance\":-0.0000010}]}"));
            server.start();
            read(server, 0);
            Assertions.assertNull(rows.get(0).getField(2));
            Assertions.assertEquals(new BigDecimal(max), rows.get(0).getField(6));
            Assertions.assertEquals(new BigDecimal("-0.000001"), rows.get(0).getField(7));
        }
    }

    @Test
    void closedReaderDoesNotIssueRequests() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(page("{}"));
            server.start();
            AbstractSingleSplitReader<SeaTunnelRow> reader =
                    source(server, 0).createReader(context);
            reader.open();
            reader.close();
            reader.pollNext(output);
            Assertions.assertEquals(0, server.getRequestCount());
            Mockito.verify(context, Mockito.never()).signalNoMoreElement();
        }
    }

    @Test
    void factoryProducesInvoiceSchemaAndDefaults() {
        Map<String, Object> config = options();
        config.remove("retry");
        config.remove("page_size");
        ReadonlyConfig settings = ReadonlyConfig.fromMap(config);
        QuickBooksSourceOptions defaults = new QuickBooksSourceOptions(settings);
        Assertions.assertEquals(100, defaults.pageSize);
        Assertions.assertEquals(3, defaults.retry);
        QuickBooksSourceFactory factory = new QuickBooksSourceFactory();
        TableSourceFactoryContext factoryContext =
                new TableSourceFactoryContext(settings, getClass().getClassLoader());
        Object created = factory.createSource(factoryContext).createSource();
        Assertions.assertEquals(factory.getSourceClass(), created.getClass());
        QuickBooksSource source = (QuickBooksSource) created;
        source.setJobContext(new JobContext().setJobMode(JobMode.BATCH));
        SeaTunnelRowType schema = source.getProducedCatalogTables().get(0).getSeaTunnelRowType();
        Assertions.assertArrayEquals(
                new String[] {
                    "id",
                    "doc_number",
                    "customer_id",
                    "currency",
                    "txn_date",
                    "due_date",
                    "total_amt",
                    "balance"
                },
                schema.getFieldNames());
        Assertions.assertEquals(LocalTimeType.LOCAL_DATE_TYPE, schema.getFieldType(4));
        Assertions.assertEquals(new DecimalType(38, 6), schema.getFieldType(7));
    }

    @Test
    void acceptsPageSizeLimitsAndProductionOriginWithoutSendingRequests() {
        Map<String, Object> config = options();
        config.put("base_url", "https://quickbooks.api.intuit.com");
        for (int size : new int[] {1, 1000}) {
            config.put("page_size", size);
            QuickBooksSourceOptions settings =
                    new QuickBooksSourceOptions(ReadonlyConfig.fromMap(config));
            Assertions.assertEquals(size, settings.pageSize);
            Assertions.assertEquals(
                    "https://quickbooks.api.intuit.com/v3/company/123/query",
                    settings.endpoint.toString());
        }
    }

    @Test
    void closeStopsRetryingWithoutCompletingTheSplit() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(429));
            server.start();
            AbstractSingleSplitReader<SeaTunnelRow> reader =
                    source(server, 3).createReader(context);
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                reader.open();
                Future<?> poll =
                        executor.submit(
                                () -> {
                                    Assertions.assertThrows(
                                            IOException.class, () -> reader.pollNext(output));
                                });
                Assertions.assertNotNull(server.takeRequest(10, TimeUnit.SECONDS));
                reader.close();
                poll.get(5, TimeUnit.SECONDS);
                Assertions.assertEquals(1, server.getRequestCount());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
            } finally {
                reader.close();
                executor.shutdownNow();
            }
        }
    }
}
