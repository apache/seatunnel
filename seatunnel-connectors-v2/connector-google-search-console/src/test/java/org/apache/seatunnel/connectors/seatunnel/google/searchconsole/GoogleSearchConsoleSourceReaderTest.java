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

package org.apache.seatunnel.connectors.seatunnel.google.searchconsole;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Reader-level tests for the max_report_rows budget across pages. */
class GoogleSearchConsoleSourceReaderTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    /** One 2-day window (2024-01-01..2024-01-02) so each test drives a single window. */
    static GoogleSearchConsoleConfig config(int rowLimit, int maxRows) {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("site", "https://www.example.com/");
        options.put("start_date", "2024-01-01");
        options.put("end_date", "2024-01-02");
        options.put("dimensions", Arrays.asList("date", "query"));
        options.put("data_state", "final");
        options.put("search_type", "web");
        options.put("window_days", 2);
        options.put("row_limit", rowLimit);
        options.put("max_report_rows", maxRows);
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
        return new GoogleSearchConsoleConfig(ReadonlyConfig.fromMap(options));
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

    static GoogleSearchConsoleHttpTransport transport(
            GoogleSearchConsoleConfig config, byte[]... pages) {
        Deque<byte[]> queue = new ArrayDeque<>(Arrays.asList(pages));
        return new GoogleSearchConsoleHttpTransport(config) {
            @Override
            Response report(String url, byte[] body, String token) throws IOException {
                byte[] page = queue.poll();
                if (page == null) {
                    throw new AssertionError("unexpected extra searchAnalytics request");
                }
                return new Response(200, page, null);
            }
        };
    }

    static class RecordingContext extends SingleSplitReaderContext {
        boolean noMoreElement;

        RecordingContext() {
            super(null);
        }

        @Override
        public void signalNoMoreElement() {
            noMoreElement = true;
        }
    }

    static Collector<SeaTunnelRow> collector(List<SeaTunnelRow> collected) {
        return new Collector<SeaTunnelRow>() {
            @Override
            public void collect(SeaTunnelRow record) {
                collected.add(record);
            }

            @Override
            public Object getCheckpointLock() {
                return collected;
            }
        };
    }

    @Test
    void rejectsOverLimitPageBeforeAnyOfItsRowsIsCollected() throws Exception {
        // row_limit 2, max_report_rows 3: page one fills 2 rows, page two (2 rows) would
        // push the report to 4, so page two must be rejected before it reaches the collector.
        GoogleSearchConsoleConfig config = config(2, 3);
        GoogleSearchConsoleHttpTransport transport =
                transport(
                        config,
                        bytes(page("2024-01-01", "alpha", "beta")),
                        bytes(page("2024-01-02", "gamma", "delta")));
        RecordingContext context = new RecordingContext();
        GoogleSearchConsoleSourceReader reader =
                new GoogleSearchConsoleSourceReader(config, context, transport);
        List<SeaTunnelRow> collected = new ArrayList<>();
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> reader.internalPollNext(collector(collected)));

            Assertions.assertTrue(error.getMessage().contains("max_report_rows"));
            Assertions.assertEquals(2, collected.size(), "only the accepted page is emitted");
            Assertions.assertEquals("alpha", collected.get(0).getField(1));
            Assertions.assertEquals("beta", collected.get(1).getField(1));
            Assertions.assertFalse(context.noMoreElement, "a failed report never finishes");
        } finally {
            reader.close();
        }
    }

    @Test
    void pageFittingRemainingAllowanceIsCollected() throws Exception {
        // row_limit 2, max_report_rows 3: 2 rows then a short 1-row page lands exactly on the
        // bound, so the whole report is accepted.
        GoogleSearchConsoleConfig config = config(2, 3);
        GoogleSearchConsoleHttpTransport transport =
                transport(
                        config,
                        bytes(page("2024-01-01", "alpha", "beta")),
                        bytes(page("2024-01-02", "gamma")));
        RecordingContext context = new RecordingContext();
        GoogleSearchConsoleSourceReader reader =
                new GoogleSearchConsoleSourceReader(config, context, transport);
        List<SeaTunnelRow> collected = new ArrayList<>();
        try {
            reader.open();
            reader.internalPollNext(collector(collected));

            Assertions.assertEquals(3, collected.size());
            Assertions.assertEquals("gamma", collected.get(2).getField(1));
            Assertions.assertTrue(context.noMoreElement);
        } finally {
            reader.close();
        }
    }
}
