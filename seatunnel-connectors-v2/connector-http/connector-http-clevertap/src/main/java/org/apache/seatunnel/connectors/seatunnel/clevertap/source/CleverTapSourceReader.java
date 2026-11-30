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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.clevertap.source.config.CleverTapSourceParameter;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpClientProvider;
import org.apache.seatunnel.connectors.seatunnel.http.client.HttpResponse;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.connectors.seatunnel.http.source.DeserializationCollector;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Reads one event's records through CleverTap's two-step Get Events API: a POST returns a cursor,
 * then GET calls with that cursor return batches until a response has no {@code next_cursor}.
 *
 * <p>In batch mode it reads the configured date range once. In streaming mode it repeats every
 * {@code poll_interval_millis}: the API only takes whole days, so each poll reads the days from the
 * newest record already emitted up to today and skips what was sent before. Progress (the newest
 * {@code ts} plus a fingerprint of each record in the recent window) is kept in checkpoints.
 */
public class CleverTapSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {

    // ponytail: fixed wait for "request still in progress"; make configurable if jobs need longer
    static final int IN_PROGRESS_MAX_ATTEMPTS = 30;

    private static final int IN_PROGRESS_CODE = 2;
    private static final int STATE_VERSION = 1;
    private static final long MAX_IDLE_SLEEP_MS = 500L;
    private static final DateTimeFormatter TS_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMddHHmmss");

    private final CleverTapSourceParameter parameter;
    private final SingleSplitReaderContext context;
    private final DeserializationCollector deserializationCollector;
    private HttpClientProvider httpClient;
    private long inProgressWaitMs = 2000L;
    private Clock clock = Clock.systemUTC();

    // Streaming progress. Guarded by the checkpoint lock.
    // ponytail: identical records in the same second collapse to one; the window map is also kept
    // whole in the checkpoint, which is fine until a single window holds millions of events
    private long watermark;
    private final Map<UUID, Long> window = new HashMap<>();
    private long nextPollAtMs;

    public CleverTapSourceReader(
            CleverTapSourceParameter parameter,
            SingleSplitReaderContext context,
            DeserializationSchema<SeaTunnelRow> deserializationSchema) {
        this(parameter, context, new DeserializationCollector(deserializationSchema));
    }

    @VisibleForTesting
    CleverTapSourceReader(
            CleverTapSourceParameter parameter,
            SingleSplitReaderContext context,
            DeserializationCollector deserializationCollector) {
        this.parameter = parameter;
        this.context = context;
        this.deserializationCollector = deserializationCollector;
    }

    @Override
    public void open() {
        httpClient = new HttpClientProvider(parameter);
    }

    @VisibleForTesting
    void setHttpClient(HttpClientProvider httpClient) {
        this.httpClient = httpClient;
    }

    @VisibleForTesting
    void setInProgressWaitMs(long inProgressWaitMs) {
        this.inProgressWaitMs = inProgressWaitMs;
    }

    @VisibleForTesting
    void setClock(Clock clock) {
        this.clock = clock;
    }

    @VisibleForTesting
    long getWatermark() {
        return watermark;
    }

    @Override
    public void close() throws IOException {
        if (httpClient != null) {
            httpClient.close();
        }
    }

    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (!Boundedness.UNBOUNDED.equals(context.getBoundedness())) {
            super.pollNext(output);
            return;
        }
        // Wait out the poll interval outside the checkpoint lock, in short slices so a checkpoint
        // barrier is never held up for the whole interval.
        long waitMs = nextPollAtMs - System.currentTimeMillis();
        if (waitMs > 0) {
            Thread.sleep(Math.min(waitMs, MAX_IDLE_SLEEP_MS));
            return;
        }
        pollOnce(output);
        nextPollAtMs = System.currentTimeMillis() + parameter.getPollIntervalMillis();
    }

    /** Batch mode: read the configured range once. */
    @Override
    public void internalPollNext(Collector<SeaTunnelRow> output) throws Exception {
        Integer toDate = parameter.getToDate();
        if (toDate == null) {
            throw new IllegalArgumentException(
                    "CleverTap option 'to_date' is required in BATCH mode");
        }
        readRange(parameter.getFromDate(), toDate, record -> emit(record, output));
        context.signalNoMoreElement();
    }

    /** Streaming mode: one poll. Emits only records not sent by an earlier poll. */
    private void pollOnce(Collector<SeaTunnelRow> output) throws Exception {
        LocalDate today = LocalDate.now(clock.withZone(parameter.getZone()));
        int toDay =
                parameter.getToDate() != null
                        ? parameter.getToDate()
                        : today.getYear() * 10000
                                + today.getMonthValue() * 100
                                + today.getDayOfMonth();
        long cutoff;
        int fromDay = parameter.getFromDate();
        synchronized (output.getCheckpointLock()) {
            cutoff = watermark > 0 ? cutoff(watermark) : 0L;
        }
        if (cutoff > 0) {
            fromDay = Math.max(fromDay, (int) (cutoff / 1_000_000L));
        }
        if (fromDay > toDay) {
            return; // the configured start date is still in the future
        }

        long[] newest = {0L};
        readRange(
                fromDay,
                toDay,
                record -> {
                    long ts = record.path("ts").asLong(0L);
                    if (ts <= 0) {
                        throw requestFailed(
                                "CleverTap record has no 'ts' field, which streaming mode needs to"
                                        + " track progress");
                    }
                    if (ts < cutoff) {
                        return;
                    }
                    UUID key =
                            UUID.nameUUIDFromBytes(
                                    record.toString().getBytes(StandardCharsets.UTF_8));
                    synchronized (output.getCheckpointLock()) {
                        if (window.putIfAbsent(key, ts) == null) {
                            emit(record, output);
                            newest[0] = Math.max(newest[0], ts);
                        }
                    }
                });

        synchronized (output.getCheckpointLock()) {
            watermark = Math.max(watermark, newest[0]);
            long keepFrom = cutoff(watermark);
            window.values().removeIf(ts -> ts < keepFrom);
        }
    }

    private long cutoff(long ts) {
        long lookback = parameter.getLookbackSeconds();
        if (lookback == 0) {
            return ts;
        }
        try {
            return Long.parseLong(
                    LocalDateTime.parse(String.valueOf(ts), TS_FORMAT)
                            .minusSeconds(lookback)
                            .format(TS_FORMAT));
        } catch (DateTimeParseException e) {
            throw requestFailed("CleverTap record has an unexpected 'ts' value: " + ts);
        }
    }

    @Override
    protected byte[] snapshotStateToBytes(long checkpointId) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(STATE_VERSION);
            out.writeLong(watermark);
            out.writeInt(window.size());
            for (Map.Entry<UUID, Long> entry : window.entrySet()) {
                out.writeLong(entry.getKey().getMostSignificantBits());
                out.writeLong(entry.getKey().getLeastSignificantBits());
                out.writeLong(entry.getValue());
            }
        }
        return bytes.toByteArray();
    }

    @Override
    protected void restoreState(byte[] restoredState) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(restoredState))) {
            int version = in.readInt();
            if (version != STATE_VERSION) {
                throw new IllegalStateException(
                        "Unsupported CleverTap source state version " + version);
            }
            watermark = in.readLong();
            window.clear();
            int size = in.readInt();
            for (int i = 0; i < size; i++) {
                UUID key = new UUID(in.readLong(), in.readLong());
                window.put(key, in.readLong());
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot restore CleverTap source state", e);
        }
    }

    private void readRange(int from, int to, RecordHandler handler) throws Exception {
        String cursor = requestCursor(parameter.requestBody(from, to));
        while (cursor != null) {
            JsonNode page = fetchPage(cursor);
            JsonNode records = page.get("records");
            if (records != null && !records.isNull()) {
                if (!records.isArray()) {
                    throw requestFailed("CleverTap response field 'records' must be an array");
                }
                for (JsonNode record : records) {
                    handler.accept(record);
                }
            }
            cursor = textOrNull(page.get("next_cursor"));
        }
    }

    private void emit(JsonNode record, Collector<SeaTunnelRow> output) throws IOException {
        deserializationCollector.collect(
                record.toString().getBytes(StandardCharsets.UTF_8), output);
    }

    private String requestCursor(String body) throws Exception {
        HttpResponse response =
                httpClient.doPost(
                        parameter.getUrl() + "?batch_size=" + parameter.getPageSize(),
                        parameter.getHeaders(),
                        body);
        JsonNode json = parseSuccess(response, "cursor request");
        String cursor = textOrNull(json.get("cursor"));
        if (cursor == null) {
            throw requestFailed("CleverTap cursor request did not return a cursor");
        }
        return cursor;
    }

    private JsonNode fetchPage(String cursor) throws Exception {
        for (int attempt = 1; ; attempt++) {
            HttpResponse response =
                    httpClient.doGet(
                            parameter.getUrl(),
                            parameter.getHeaders(),
                            Collections.singletonMap("cursor", cursor));
            JsonNode json = parse(response);
            if (json != null && json.path("code").asInt(-1) == IN_PROGRESS_CODE) {
                if (attempt >= IN_PROGRESS_MAX_ATTEMPTS) {
                    throw requestFailed(
                            "CleverTap export was still in progress after "
                                    + IN_PROGRESS_MAX_ATTEMPTS
                                    + " attempts");
                }
                Thread.sleep(inProgressWaitMs);
                continue;
            }
            return parseSuccess(response, "page request");
        }
    }

    private static JsonNode parse(HttpResponse response) {
        String content = response.getContent();
        if (content == null || content.trim().isEmpty()) {
            return null;
        }
        try {
            return JsonUtils.stringToJsonNode(content);
        } catch (Exception e) {
            return null;
        }
    }

    private static JsonNode parseSuccess(HttpResponse response, String step) {
        JsonNode json = parse(response);
        if (json == null) {
            throw requestFailed(
                    "CleverTap "
                            + step
                            + " returned an empty or invalid JSON response (HTTP "
                            + response.getCode()
                            + ")");
        }
        boolean ok = response.getCode() >= 200 && response.getCode() < 300;
        if (!ok || !"success".equals(json.path("status").asText())) {
            throw requestFailed(
                    "CleverTap "
                            + step
                            + " failed with HTTP "
                            + response.getCode()
                            + ": "
                            + json.path("error").asText("unknown error"));
        }
        return json;
    }

    private static String textOrNull(JsonNode node) {
        if (node == null || node.isNull() || node.asText().trim().isEmpty()) {
            return null;
        }
        return node.asText();
    }

    private static HttpConnectorException requestFailed(String message) {
        return new HttpConnectorException(HttpConnectorErrorCode.REQUEST_FAILED, message);
    }

    @FunctionalInterface
    private interface RecordHandler {
        void accept(JsonNode record) throws IOException;
    }
}
