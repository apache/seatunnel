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
import java.util.Iterator;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;

/**
 * Reads one event's records through CleverTap's two-step Get Events API: a POST returns a cursor,
 * then GET calls with that cursor return batches until a response has no {@code next_cursor}.
 *
 * <p>Batch mode reads the configured date range once and keeps no state: a restarted batch job
 * reads the range again from the start. Streaming mode repeats every {@code poll_interval_millis}.
 * The API only takes whole days, so each poll reads the days from the newest record already emitted
 * up to today and skips records it has sent before. Progress (the newest {@code ts} plus an
 * identity for each record in the recent window) is kept in checkpoints.
 *
 * <p>No network call or wait happens while the checkpoint lock is held; only emitting a record and
 * updating progress do.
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
    private Sleeper sleeper = Thread::sleep;

    // Streaming progress. Guarded by the checkpoint lock.
    // ponytail: records with the same ts, user and event data count as one; the window map is kept
    // whole in the checkpoint, so a first scan of a huge day holds one entry per record until the
    // poll ends (the window shrinks to lookback_seconds afterwards)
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

    /** Both today's date and the poll schedule use this clock. */
    @VisibleForTesting
    void setClock(Clock clock) {
        this.clock = clock;
    }

    @VisibleForTesting
    void setSleeper(Sleeper sleeper) {
        this.sleeper = sleeper;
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
        if (Boundedness.UNBOUNDED.equals(context.getBoundedness())) {
            pollStreaming(output);
        } else {
            pollBatch(output);
        }
    }

    /** Batch mode: read the configured range once, then signal the end. */
    private void pollBatch(Collector<SeaTunnelRow> output) throws Exception {
        if (noMoreSplits) {
            return;
        }
        Integer configuredTo = parameter.getToDate();
        if (configuredTo == null) {
            throw new IllegalArgumentException(
                    "CleverTap option 'to_date' is required in BATCH mode");
        }
        int today = dayOf(today());
        if (parameter.getFromDate() > today) {
            throw new IllegalArgumentException(
                    "CleverTap option 'from_date' is in the future (today is "
                            + today
                            + " in time zone "
                            + parameter.getZone()
                            + "); the API rejects future dates");
        }
        readRange(
                parameter.getFromDate(),
                Math.min(configuredTo, today),
                record -> {
                    synchronized (output.getCheckpointLock()) {
                        emit(record, output);
                    }
                });
        synchronized (output.getCheckpointLock()) {
            noMoreSplits = true;
            context.signalNoMoreElement();
        }
    }

    private void pollStreaming(Collector<SeaTunnelRow> output) throws Exception {
        // Wait out the poll interval outside the checkpoint lock, in short slices so a checkpoint
        // barrier is never held up for the whole interval.
        long waitMs = nextPollAtMs - clock.millis();
        if (waitMs > 0) {
            sleeper.sleep(Math.min(waitMs, MAX_IDLE_SLEEP_MS));
            return;
        }
        pollOnce(output);
        nextPollAtMs = clock.millis() + parameter.getPollIntervalMillis();
    }

    /** Streaming mode: one poll. Emits only records not sent by an earlier poll. */
    private void pollOnce(Collector<SeaTunnelRow> output) throws Exception {
        int today = dayOf(today());
        int toDay = parameter.getToDate() != null ? Math.min(parameter.getToDate(), today) : today;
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
                    UUID key = identity(record);
                    synchronized (output.getCheckpointLock()) {
                        if (window.putIfAbsent(key, ts) == null) {
                            emit(record, output);
                            newest[0] = Math.max(newest[0], ts);
                        }
                    }
                });

        synchronized (output.getCheckpointLock()) {
            watermark = Math.max(watermark, newest[0]);
            if (watermark > 0) {
                long keepFrom = cutoff(watermark);
                window.values().removeIf(ts -> ts < keepFrom);
            }
        }
    }

    /**
     * Identity of one event for de-duplication: its time, user and event data. The rest of a record
     * (profile details, per-window event summaries) can change between two reads of the same event,
     * and object member order is not significant.
     */
    @VisibleForTesting
    static UUID identity(JsonNode record) {
        StringBuilder id = new StringBuilder();
        id.append(record.path("ts").asLong(0L)).append('|');
        id.append(record.path("profile").path("objectId").asText("")).append('|');
        canonical(record.get("event_props"), id);
        id.append('|');
        canonical(record.get("session_props"), id);
        return UUID.nameUUIDFromBytes(id.toString().getBytes(StandardCharsets.UTF_8));
    }

    private static void canonical(JsonNode node, StringBuilder out) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            out.append("null");
        } else if (node.isObject()) {
            TreeSet<String> names = new TreeSet<>();
            Iterator<String> fieldNames = node.fieldNames();
            while (fieldNames.hasNext()) {
                names.add(fieldNames.next());
            }
            out.append('{');
            boolean first = true;
            for (String name : names) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                out.append(JsonUtils.toJsonString(name)).append(':');
                canonical(node.get(name), out);
            }
            out.append('}');
        } else if (node.isArray()) {
            out.append('[');
            for (int i = 0; i < node.size(); i++) {
                if (i > 0) {
                    out.append(',');
                }
                canonical(node.get(i), out);
            }
            out.append(']');
        } else {
            out.append(node.toString());
        }
    }

    private LocalDate today() {
        return LocalDate.now(clock.withZone(parameter.getZone()));
    }

    private static int dayOf(LocalDate date) {
        return date.getYear() * 10000 + date.getMonthValue() * 100 + date.getDayOfMonth();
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
        // CleverTap returns cursors already percent-escaped (for example "...%2F..."), meant to be
        // pasted into the URL as they are. The HTTP client escapes parameter values itself, so
        // hand it the decoded value; it then puts the same escapes on the wire.
        Map<String, String> params = Collections.singletonMap("cursor", percentDecode(cursor));
        for (int attempt = 1; ; attempt++) {
            HttpResponse response =
                    httpClient.doGet(parameter.getUrl(), parameter.getHeaders(), params);
            JsonNode json = parse(response);
            if (json != null && json.path("code").asInt(-1) == IN_PROGRESS_CODE) {
                if (attempt >= IN_PROGRESS_MAX_ATTEMPTS) {
                    throw requestFailed(
                            "CleverTap export was still in progress after "
                                    + IN_PROGRESS_MAX_ATTEMPTS
                                    + " attempts");
                }
                sleeper.sleep(inProgressWaitMs);
                continue;
            }
            return parseSuccess(response, "page request");
        }
    }

    /** Decodes %XX escapes only. Unlike URLDecoder it leaves '+' alone. */
    @VisibleForTesting
    static String percentDecode(String value) {
        if (value.indexOf('%') < 0) {
            return value;
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(value.length());
        int i = 0;
        while (i < value.length()) {
            char c = value.charAt(i);
            if (c == '%'
                    && i + 2 < value.length()
                    && isHex(value.charAt(i + 1))
                    && isHex(value.charAt(i + 2))) {
                bytes.write(Integer.parseInt(value.substring(i + 1, i + 3), 16));
                i += 3;
            } else {
                int codePoint = value.codePointAt(i);
                byte[] encoded =
                        new String(Character.toChars(codePoint)).getBytes(StandardCharsets.UTF_8);
                bytes.write(encoded, 0, encoded.length);
                i += Character.charCount(codePoint);
            }
        }
        return new String(bytes.toByteArray(), StandardCharsets.UTF_8);
    }

    private static boolean isHex(char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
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

    /** Sleeping is injectable so tests do not depend on the wall clock. */
    @FunctionalInterface
    interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }
}
