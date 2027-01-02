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

package org.apache.seatunnel.engine.server.trace;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;

import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** One opt-in capture window shared by a job's local tasks. Only projected JSON is retained. */
public final class StainTraceCapture {
    private static final String PREFIX = "stain_trace.data_capture.";
    private static final Option<Boolean> ENABLED =
            Options.key(PREFIX + "enabled")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Allow runtime capture of sampled rows.");
    private static final Option<List<String>> INCLUDE =
            Options.key(PREFIX + "include_fields")
                    .listType()
                    .defaultValue(Collections.emptyList())
                    .withDescription("Only these exact column names may be shown.");
    private static final Option<List<String>> MASK =
            Options.key(PREFIX + "mask_fields")
                    .listType()
                    .defaultValue(Collections.emptyList())
                    .withDescription("Always redact these columns.");
    private static final Option<Integer> ROWS =
            Options.key(PREFIX + "max_rows")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Maximum distinct traces per worker (1-1000).");
    private static final Option<Integer> BYTES =
            Options.key(PREFIX + "max_bytes")
                    .intType()
                    .defaultValue(1048576)
                    .withDescription("Maximum UTF-8 snapshot bytes per worker (1-1048576).");
    private static final Option<Integer> TIMEOUT =
            Options.key(PREFIX + "timeout_seconds")
                    .intType()
                    .defaultValue(30)
                    .withDescription("Capture duration in seconds (1-300).");
    private static final Option<Integer> RETENTION =
            Options.key(PREFIX + "retention_minutes")
                    .intType()
                    .defaultValue(10)
                    .withDescription("Minutes to retain samples after the window (1-60).");

    private final Set<String> include;
    private final Set<String> mask;
    private final int maxRows;
    private final int maxBytes;
    private final long start;
    private final long deadline;
    private final long expires;
    private final List<String> samples = new ArrayList<>();
    // A sink's write catalog can rename or reorder fields. Match the exact upstream row instead.
    private final Map<Long, Projection> projections = new LinkedHashMap<>();

    private static final class Projection {
        private final WeakReference<SeaTunnelRow> row;
        private final Map<String, Integer> positions = new LinkedHashMap<>();

        private Projection(SeaTunnelRow row, SeaTunnelRowType type, Set<String> include) {
            this.row = new WeakReference<>(row);
            if (type == null || type.getTotalFields() != row.getArity()) {
                return;
            }
            String[] names = type.getFieldNames();
            for (int i = 0; i < names.length; i++) {
                if (include.contains(names[i]) && positions.put(names[i], i) != null) {
                    throw new IllegalArgumentException("Ambiguous column");
                }
            }
        }
    }

    private int bytes;
    private int skipped;
    private volatile boolean stopped;
    private ScheduledFuture<?> eviction;

    public static StainTraceCapture create(Map<String, Object> env, long start) {
        if (env == null
                || !(env.get("stain_trace") instanceof Map)
                || !Boolean.parseBoolean(
                        String.valueOf(((Map<?, ?>) env.get("stain_trace")).get("enabled")))) {
            return null;
        }
        ReadonlyConfig config = ReadonlyConfig.fromMap(env);
        return config.get(ENABLED) ? new StainTraceCapture(config, start) : null;
    }

    private StainTraceCapture(ReadonlyConfig config, long start) {
        this.start = start;
        maxRows = limit(config, ROWS, 1000);
        maxBytes = limit(config, BYTES, 1048576);
        deadline = start + TimeUnit.SECONDS.toMillis(limit(config, TIMEOUT, 300));
        expires = deadline + TimeUnit.MINUTES.toMillis(limit(config, RETENTION, 60));
        include = new HashSet<>(config.get(INCLUDE));
        mask = new HashSet<>(config.get(MASK));
        if (include.isEmpty()
                || include.size() > 64
                || include.stream().anyMatch(s -> s == null || s.isEmpty() || s.length() > 128)) {
            throw new IllegalArgumentException("Expected 1 to 64 explicit capture columns");
        }
    }

    private static int limit(ReadonlyConfig config, Option<Integer> option, int maximum) {
        int value = config.get(option);
        if (value < 1 || value > maximum) {
            throw new IllegalArgumentException("Invalid " + option.key());
        }
        return value;
    }

    /** Evict even when a streaming job becomes idle and no more REST requests arrive. */
    public synchronized void scheduleExpiry(ScheduledExecutorService executor) {
        // The timer must not retain any samples after the last task has gone away.
        WeakReference<StainTraceCapture> ref = new WeakReference<>(this);
        eviction =
                executor.schedule(
                        () -> {
                            StainTraceCapture capture = ref.get();
                            if (capture != null) {
                                capture.clear();
                            }
                        },
                        Math.max(0L, expires - System.currentTimeMillis()),
                        TimeUnit.MILLISECONDS);
    }

    public synchronized void clear() {
        stopped = true;
        samples.clear();
        projections.clear();
        bytes = 0;
        if (eviction != null) {
            eviction.cancel(false);
            eviction = null;
        }
    }

    public boolean active(long now) {
        return !stopped && now < deadline;
    }

    public synchronized void stop() {
        stopped = true;
        projections.clear();
    }

    /** After stop or timeout the hot path needs only a volatile read. */
    public boolean recording() {
        if (!stopped && System.currentTimeMillis() >= deadline) {
            stop();
        }
        return !stopped;
    }

    /** Match multi-table records by identity. Never guess a column position on a mismatch. */
    public static SeaTunnelRowType schema(List<CatalogTable> tables, SeaTunnelRow row) {
        for (CatalogTable table : tables) {
            if (tables.size() == 1 || table.getTablePath().getFullName().equals(row.getTableId())) {
                return table.getSeaTunnelRowType();
            }
        }
        return null;
    }

    /**
     * Project before a plugin can mutate or reuse the row. A diagnostic failure must not fail a
     * job.
     */
    public void record(
            byte[] payload,
            long taskId,
            String stage,
            SeaTunnelRow row,
            Supplier<SeaTunnelRowType> schema) {
        if (!active(System.currentTimeMillis())
                || !StainTracePayload.isValid(payload)
                || StainTracePayload.readStartTsMs(payload) < start) {
            return;
        }
        long traceId = StainTracePayload.readTraceId(payload);
        Projection projection;
        synchronized (this) {
            if (bytes >= maxBytes
                    || (projections.size() >= maxRows && !projections.containsKey(traceId))) {
                skipped++;
                return;
            }
            // Rows already in a queue when capture starts have no trustworthy input positions.
            // Do not let them consume the window's quota before a source has emitted a sample.
            if (schema == null && !projections.containsKey(traceId)) {
                skipped++;
                return;
            }
            projection = projections.get(traceId);
            // A failed transformation or an oversized new projection must never reuse old
            // positions.
            if (schema != null && projection != null) {
                projections.put(traceId, null);
            }
        }
        try {
            if (schema != null) {
                projection = new Projection(row, schema.get(), include);
            }
            JsonObject fields = new JsonObject();
            if (projection != null && projection.row.get() == row) {
                for (Map.Entry<String, Integer> field : projection.positions.entrySet()) {
                    String name = field.getKey();
                    fields.add(
                            name,
                            mask.contains(name) ? "***" : scalar(row.getField(field.getValue())));
                }
            }
            String value =
                    new JsonObject()
                            .add("traceId", String.format("%032x", traceId))
                            .add("taskId", Long.toString(taskId))
                            .add("stage", stage)
                            .add("fields", fields)
                            .toString();
            append(
                    traceId,
                    value,
                    value.getBytes(StandardCharsets.UTF_8).length,
                    schema == null ? null : projection);
        } catch (RuntimeException ignored) {
            // Count unsupported schemas without logging row contents or plugin exception text.
            synchronized (this) {
                skipped++;
            }
        }
    }

    /** Read only previously verified positions for this row, across the local task queue. */
    public void recordSink(byte[] payload, long taskId, long actionId, SeaTunnelRow row) {
        record(payload, taskId, "SINK_IN:" + actionId, row, null);
    }

    private static String scalar(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof String) {
            return ((String) value).length() <= 1024 ? (String) value : "[oversize]";
        }
        if (value instanceof Boolean
                || value instanceof Integer
                || value instanceof Long
                || value instanceof Short
                || value instanceof Byte
                || value instanceof Double
                || value instanceof Float
                || value instanceof java.math.BigDecimal) {
            return value.toString();
        }
        return "[unsupported]";
    }

    private synchronized void append(long id, String sample, int size, Projection projection) {
        if (!active(System.currentTimeMillis())) {
            return;
        }
        if (size > maxBytes - bytes
                || (projections.size() >= maxRows && !projections.containsKey(id))) {
            skipped++;
            return;
        }
        if (projection != null) {
            projections.put(id, projection);
        }
        samples.add(sample);
        bytes += size;
    }

    /**
     * Copy the immutable strings under the lock and build the REST response off the task thread.
     */
    public JsonObject snapshot(long now, boolean read) {
        List<String> copy;
        JsonObject result;
        synchronized (this) {
            if (now >= expires) {
                clear();
                return new JsonObject().add("status", "EXPIRED");
            }
            result =
                    new JsonObject()
                            .add("status", active(now) ? "ACTIVE" : "STOPPED")
                            .add("startTime", start)
                            .add("deadline", deadline)
                            .add("expires", expires)
                            .add("bytes", bytes)
                            .add("skipped", skipped);
            if (!read) {
                return result;
            }
            copy = new ArrayList<>(samples);
        }
        JsonArray rows = new JsonArray();
        copy.forEach(s -> rows.add(Json.parse(s)));
        return result.add("samples", rows);
    }
}
