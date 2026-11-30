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

package org.apache.seatunnel.connectors.seatunnel.clevertap.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.clevertap.source.config.CleverTapSourceParameter;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpClientProvider;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Streaming (polling) mode: no duplicates between polls, late events, saved state, date range. */
public class CleverTapSourceStreamingTest {

    private static Map<String, Object> options() {
        Map<String, Object> options = new HashMap<>();
        options.put("base_url", "http://localhost:8099");
        options.put("account_id", "ACCOUNT");
        options.put("passcode", "SECRET");
        options.put("event_name", "App Launched");
        options.put("from_date", 20240101);
        options.put("poll_interval_millis", 0);
        return options;
    }

    private static CleverTapSourceReader reader(
            Map<String, Object> options, FakeApi api, List<SeaTunnelRow> rows) {
        CleverTapSourceParameter parameter = new CleverTapSourceParameter();
        parameter.buildWithConfig(ReadonlyConfig.fromMap(options));
        CleverTapSourceReader reader =
                new CleverTapSourceReader(
                        parameter, new StreamingContext(), new JsonTextDeserializationSchema());
        reader.setHttpClient(api);
        reader.setInProgressWaitMs(0);
        reader.setClock(Clock.fixed(Instant.parse("2024-01-05T10:00:00Z"), ZoneOffset.UTC));
        return reader;
    }

    private static void poll(CleverTapSourceReader reader, List<SeaTunnelRow> rows)
            throws Exception {
        reader.pollNext(
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        rows.add(record);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return rows;
                    }
                });
    }

    private static String record(long ts, String user) {
        return "{\"ts\":" + ts + ",\"profile\":{\"objectId\":\"" + user + "\"}}";
    }

    @Test
    public void testSecondPollOnlyEmitsNewRecords() throws Exception {
        FakeApi api = new FakeApi();
        api.records.add(record(20240102120000L, "u1"));
        api.records.add(record(20240102120001L, "u2"));
        List<SeaTunnelRow> rows = new ArrayList<>();
        CleverTapSourceReader reader = reader(options(), api, rows);

        poll(reader, rows);
        Assertions.assertEquals(2, rows.size());
        Assertions.assertEquals(20240102120001L, reader.getWatermark());

        poll(reader, rows); // CleverTap returns the whole day again: nothing new
        Assertions.assertEquals(2, rows.size());

        api.records.add(record(20240102120001L, "u3")); // same second as the watermark
        api.records.add(record(20240102120500L, "u4"));
        poll(reader, rows);
        Assertions.assertEquals(4, rows.size());
        Assertions.assertEquals(20240102120500L, reader.getWatermark());
    }

    @Test
    public void testLookbackPicksUpLateEventsOnly() throws Exception {
        Map<String, Object> options = options();
        options.put("lookback_seconds", 60);
        FakeApi api = new FakeApi();
        api.records.add(record(20240102120100L, "u1"));
        List<SeaTunnelRow> rows = new ArrayList<>();
        CleverTapSourceReader reader = reader(options, api, rows);
        poll(reader, rows);

        api.records.add(record(20240102120045L, "late")); // 15s behind: inside the window
        api.records.add(record(20240102115900L, "too-old")); // 2 min behind: outside
        poll(reader, rows);

        Assertions.assertEquals(2, rows.size());
        Assertions.assertTrue(((String) rows.get(1).getField(0)).contains("late"));
    }

    @Test
    public void testProgressSurvivesRestoreFromCheckpoint() throws Exception {
        FakeApi api = new FakeApi();
        api.records.add(record(20240102120000L, "u1"));
        List<SeaTunnelRow> rows = new ArrayList<>();
        CleverTapSourceReader first = reader(options(), api, rows);
        poll(first, rows);
        byte[] state = first.snapshotState(1L).get(0).getState();

        List<SeaTunnelRow> afterRestart = new ArrayList<>();
        CleverTapSourceReader restored = reader(options(), api, afterRestart);
        restored.addSplits(Collections.singletonList(new SingleSplit(state)));
        poll(restored, afterRestart);
        Assertions.assertTrue(afterRestart.isEmpty());
        Assertions.assertEquals(20240102120000L, restored.getWatermark());

        api.records.add(record(20240102120030L, "u2"));
        poll(restored, afterRestart);
        Assertions.assertEquals(1, afterRestart.size());
    }

    @Test
    public void testDateRangeFollowsWatermarkAndTimezone() throws Exception {
        FakeApi api = new FakeApi();
        api.records.add(record(20240103090000L, "u1"));
        List<SeaTunnelRow> rows = new ArrayList<>();
        CleverTapSourceReader reader = reader(options(), api, rows);

        poll(reader, rows);
        Assertions.assertEquals(
                "{\"event_name\":\"App Launched\",\"from\":20240101,\"to\":20240105}",
                api.bodies.get(0));
        poll(reader, rows);
        Assertions.assertEquals(
                "{\"event_name\":\"App Launched\",\"from\":20240103,\"to\":20240105}",
                api.bodies.get(1));

        // 2024-01-05 20:00 UTC is already 2024-01-06 in Kolkata
        Map<String, Object> kolkata = options();
        kolkata.put("timezone", "Asia/Kolkata");
        kolkata.put("to_date", null);
        kolkata.remove("to_date");
        CleverTapSourceReader local = reader(kolkata, api, rows);
        local.setClock(Clock.fixed(Instant.parse("2024-01-05T20:00:00Z"), ZoneOffset.UTC));
        poll(local, rows);
        Assertions.assertTrue(api.bodies.get(2).contains("\"to\":20240106"));
    }

    @Test
    public void testNothingToReadBeforeTheStartDate() throws Exception {
        Map<String, Object> options = options();
        options.put("from_date", 20250101);
        FakeApi api = new FakeApi();
        List<SeaTunnelRow> rows = new ArrayList<>();

        poll(reader(options, api, rows), rows);

        Assertions.assertTrue(api.bodies.isEmpty());
    }

    @Test
    public void testWaitsForThePollInterval() throws Exception {
        Map<String, Object> options = options();
        options.put("poll_interval_millis", 60_000);
        FakeApi api = new FakeApi();
        api.records.add(record(20240102120000L, "u1"));
        List<SeaTunnelRow> rows = new ArrayList<>();
        CleverTapSourceReader reader = reader(options, api, rows);

        poll(reader, rows);
        poll(reader, rows); // interval not over: idles instead of calling the API

        Assertions.assertEquals(1, api.bodies.size());
        Assertions.assertEquals(1, rows.size());
    }

    @Test
    public void testRecordWithoutTimestampFails() {
        FakeApi api = new FakeApi();
        api.records.add("{\"profile\":{\"objectId\":\"u1\"}}");
        List<SeaTunnelRow> rows = new ArrayList<>();

        Assertions.assertThrows(
                HttpConnectorException.class, () -> poll(reader(options(), api, rows), rows));
    }

    /** Behaves like the API: every request returns all stored records for the range. */
    private static final class FakeApi extends HttpClientProvider {

        private final List<String> records = new ArrayList<>();
        private final List<String> bodies = new ArrayList<>();

        private FakeApi() {
            super(new HttpParameter());
        }

        @Override
        public HttpResponse doPost(String url, Map<String, String> headers, String body) {
            bodies.add(body);
            return new HttpResponse(200, "{\"status\":\"success\",\"cursor\":\"c\"}");
        }

        @Override
        public HttpResponse doGet(
                String url, Map<String, String> headers, Map<String, String> params) {
            return new HttpResponse(
                    200,
                    "{\"status\":\"success\",\"records\":[" + String.join(",", records) + "]}");
        }
    }

    private static final class StreamingContext extends SingleSplitReaderContext {

        private StreamingContext() {
            super(null);
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.UNBOUNDED;
        }
    }

    private static final class JsonTextDeserializationSchema
            implements DeserializationSchema<SeaTunnelRow> {

        private final SeaTunnelRowType producedType =
                new SeaTunnelRowType(
                        new String[] {"json"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});

        @Override
        public SeaTunnelRow deserialize(byte[] message) {
            return new SeaTunnelRow(new Object[] {new String(message, StandardCharsets.UTF_8)});
        }

        @Override
        public SeaTunnelDataType<SeaTunnelRow> getProducedType() {
            return producedType;
        }
    }
}
