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
package org.apache.seatunnel.connectors.seatunnel.influxdbv2;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.function.RunnableWithException;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Exercises typed nested projections, byte boundaries and sticky native failures in packaged
 * writers.
 *
 * <p>Actual Zeta tests separately verify database state and a terminal engine savepoint.
 */
public final class InfluxV2RecoveryProbe {
    private static final long EPOCH = 1704067200000000000L;

    private InfluxV2RecoveryProbe() {}

    /**
     * Flushes literal typed rows over the independent native HTTPS peer or proves zero traffic.
     *
     * <p>The peer checks actual encoded bytes without calling production serialization helpers.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = base(args[0]);
        String mode = args[1];
        if (mode.equals("interrupt")) {
            interrupted(options);
            return;
        }
        if (mode.equals("typed")) {
            typed(options);
            return;
        }
        if (mode.equals("bytes")) {
            options.put("batch_bytes", 64);
            exactBytes(options);
        }
        if (mode.equals("bounds")) options.put("batch_rows", 2);
        if (mode.equals("failure")) options.put("batch_rows", 1);
        if (mode.equals("clock")) {
            options.remove("time_field");
            options.put("precision", "ms");
        }
        InfluxV2Config config = new InfluxV2Config(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Context context = new Context();
        InfluxV2Writer writer = new InfluxV2Writer(config, type(), context);
        try {
            if (mode.equals("failure")) {
                IOException retained = null;
                try {
                    writer.write(point(EPOCH, 7L));
                } catch (IOException failure) {
                    require(
                            failure.getMessage().contains("may have partially applied"),
                            "native partial write");
                    retained = failure;
                }
                require(retained != null, "partial native failure must propagate");
                for (int call = 0; call < 3; call++) {
                    try {
                        if (call == 0) writer.prepareCommit();
                        else if (call == 1) writer.write(point(EPOCH + 1, 8L));
                        else context.flush.run();
                        throw new AssertionError("failed batch became writable");
                    } catch (IOException failure) {
                        require(
                                failure == retained,
                                "same failed batch remains sticky without another POST");
                    }
                }
                writer.abortPrepare();
                writer.close();
                return;
            }
            require(
                    mode.equals("bytes") || mode.equals("bounds") || mode.equals("clock"),
                    "known probe mode");
            writer.write(point(mode.equals("bounds") ? -9223372036854775806L : EPOCH, 7L));
            if (mode.equals("bytes") || mode.equals("bounds"))
                writer.write(point(mode.equals("bounds") ? 9223372036854775806L : EPOCH + 1, 8L));
            require(context.deferred, "engine outcomes wait for a real flush");
            context.flush.run();
            writer.prepareCommit(10);
            require(
                    writer.snapshotState(10).isEmpty(),
                    "only confirmed writes precede an empty native transaction state");
            context.flush.run();
            writer.prepareCommit(11);
        } finally {
            writer.close();
        }
    }

    private static void interrupted(Map<String, Object> options) throws Exception {
        options.put("batch_rows", 1);
        options.put("request_timeout_ms", 60000);
        options.put("operation_timeout_ms", 120000);
        InfluxV2Writer writer =
                new InfluxV2Writer(
                        new InfluxV2Config(ReadonlyConfig.fromMap(options)), type(), new Context());
        AtomicReference<Throwable> outcome = new AtomicReference<>();
        Thread caller =
                new Thread(
                        () -> {
                            try {
                                writer.write(point(EPOCH, 7L));
                            } catch (Throwable failure) {
                                outcome.set(failure);
                            }
                        },
                        "native-influx-interrupted-caller");
        caller.start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            Path started = Path.of("/tmp/influxdbv2-peer/probe-interrupt.started");
            while (!Files.exists(started) && System.nanoTime() - deadline < 0 && caller.isAlive())
                Thread.sleep(10);
            require(
                    Files.exists(started),
                    "native request is actually blocked before cancellation");
            caller.interrupt();
            caller.join(3000);
            require(
                    !caller.isAlive(),
                    "caller interruption must abort socket I/O before manual writer close");
            require(
                    outcome.get() instanceof IOException
                            && outcome.get()
                                    .getMessage()
                                    .contains("native POST outcome is unknown"),
                    "interrupted write remains an uncertain un-retried outcome");
        } finally {
            writer.close();
            caller.join(3000);
        }
    }

    private static void exactBytes(Map<String, Object> options) throws Exception {
        SeaTunnelRowType strings =
                new SeaTunnelRowType(
                        new String[] {"metric", "host", "point_time", "value"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.STRING_TYPE
                        });
        try (InfluxV2Writer writer =
                new InfluxV2Writer(
                        new InfluxV2Config(ReadonlyConfig.fromMap(options)),
                        strings,
                        new Context())) {
            writer.write(new SeaTunnelRow(new Object[] {"cpu", "h", EPOCH, "x".repeat(24)}));
            try {
                writer.write(new SeaTunnelRow(new Object[] {"cpu", "h", EPOCH, "x".repeat(25)}));
                throw new AssertionError("65 byte point fit into a 64 byte budget");
            } catch (InfluxV2Exception expected) {
                require(expected.getMessage().contains("batch_bytes"), "exact byte limit");
            }
            writer.write(new SeaTunnelRow(new Object[] {"cpu", "h", EPOCH, "界".repeat(8)}));
            try {
                writer.write(
                        new SeaTunnelRow(new Object[] {"cpu", "h", EPOCH, "界".repeat(8) + "x"}));
                throw new AssertionError("65 UTF-8 bytes passed a 64 byte budget");
            } catch (InfluxV2Exception expected) {
                require(expected.getMessage().contains("batch_bytes"), "UTF-8 wire byte limit");
            }
            writer.prepareCommit();
        }
    }

    private static void typed(Map<String, Object> options) throws Exception {
        options.put("time_field", "point_time");
        options.put("tag_fields", List.of("/payload/ta~1g~0h"));
        options.put(
                "value_fields",
                List.of("/payload/value", "/payload/ratio", "/payload/flag", "/payload/text"));
        SeaTunnelRowType nested =
                new SeaTunnelRowType(
                        new String[] {"ta/g~h", "value", "ratio", "flag", "text"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE,
                            BasicType.LONG_TYPE,
                            new DecimalType(8, 2),
                            BasicType.BOOLEAN_TYPE,
                            BasicType.STRING_TYPE
                        });
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"metric", "point_time", "payload"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.STRING_TYPE, LocalTimeType.OFFSET_DATE_TIME_TYPE, nested
                        });
        InfluxV2Config config = new InfluxV2Config(ReadonlyConfig.fromMap(options));
        Context context = new Context();
        try (InfluxV2Writer writer = new InfluxV2Writer(config, schema, context)) {
            writer.write(
                    new SeaTunnelRow(
                            new Object[] {
                                "probe",
                                OffsetDateTime.parse("2024-01-01T01:00:00+01:00"),
                                new SeaTunnelRow(
                                        new Object[] {
                                            "west zone",
                                            Long.MAX_VALUE,
                                            new BigDecimal("12.50"),
                                            true,
                                            "quoted \"x\" and \\ y"
                                        })
                            }));
            context.flush.run();
            writer.prepareCommit(1);
            require(
                    writer.snapshotState(1).isEmpty(),
                    "nested typed batch acknowledged before checkpoint");
        }
    }

    private static void zero(InfluxV2Config config, Map<String, Object> options) throws Exception {
        Context context = new Context();
        try (InfluxV2Writer writer = new InfluxV2Writer(config, type(), context)) {
            writer.prepareCommit(0);
            context.flush.run();
            for (int invalid = 0; invalid < 6; invalid++) {
                SeaTunnelRow row = point(EPOCH, 7L);
                if (invalid == 0) row.setRowKind(RowKind.DELETE);
                if (invalid == 1) row.setField(0, "#invalid-measurement");
                if (invalid == 2) row.setField(2, null);
                if (invalid == 3) row.setField(3, null);
                if (invalid == 4) row.setField(3, Double.NaN);
                if (invalid == 5) row.setField(1, "invalid\nline");
                try {
                    writer.write(row);
                    throw new AssertionError("invalid native point accepted");
                } catch (InfluxV2Exception rejected) {
                    require(
                            rejected.getMessage() != null
                                    && !rejected.getMessage().contains("invalid\nline"),
                            "sanitized row failure");
                }
            }
            // Buffering one valid point then closing must not write during cancellation cleanup.
            writer.write(point(EPOCH, 7L));
            writer.abortPrepare();
            writer.close();
        }
        for (long invalid : new long[] {Long.MIN_VALUE, Long.MAX_VALUE}) {
            try (InfluxV2Writer writer = new InfluxV2Writer(config, type(), new Context())) {
                try {
                    writer.write(point(invalid, 7L));
                    throw new AssertionError("out-of-range nanosecond timestamp accepted");
                } catch (InfluxV2Exception expected) {
                    require(expected.getMessage().contains("timestamp"), "native timestamp limit");
                }
            }
        }
        Map<String, Object> retention = new HashMap<>(options);
        retention.put("create_bucket", true);
        retention.put("retention_seconds", 9223372037L);
        try {
            new InfluxV2Config(ReadonlyConfig.fromMap(retention));
            throw new AssertionError("native retention nanoseconds overflow accepted");
        } catch (IllegalArgumentException expected) {
            require(expected.getMessage().contains("retention_seconds"), "retention bound");
        }
        Map<String, Object> duplicate = new HashMap<>(options);
        duplicate.put("value_fields", List.of("host", "value"));
        boolean rejected = false;
        try (InfluxV2Writer ignored =
                new InfluxV2Writer(
                        new InfluxV2Config(ReadonlyConfig.fromMap(duplicate)),
                        type(),
                        new Context())) {
            throw new AssertionError("tag/field native key collision accepted");
        } catch (IllegalArgumentException expected) {
            rejected = true;
        }
        require(rejected, "ambiguous native key fails before any request");
    }

    private static Map<String, Object> base(String trust) {
        Map<String, Object> options = new HashMap<>();
        options.put("url", "https://influx-fixture.invalid");
        options.put("token", "synthetic-influx-token+/=");
        options.put("organization", "org +/=数据");
        options.put("bucket", "bucket +/=数据");
        options.put("measurement_field", "metric");
        options.put("time_field", "point_time");
        options.put("tag_fields", List.of("host"));
        options.put("value_fields", List.of("value"));
        options.put("tls_trust_certificate", trust);
        options.put("batch_rows", 1000);
        options.put("max_retries", 0);
        return options;
    }

    private static SeaTunnelRowType type() {
        return new SeaTunnelRowType(
                new String[] {"metric", "host", "point_time", "value"},
                new SeaTunnelDataType<?>[] {
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.LONG_TYPE,
                    BasicType.LONG_TYPE
                });
    }

    private static SeaTunnelRow point(long time, Long value) {
        return new SeaTunnelRow(new Object[] {"cpu", "h", time, value});
    }

    private static void require(boolean value, String message) {
        if (!value) throw new AssertionError(message);
    }

    /**
     * Captures the actual engine flush registration and deferred-outcome opt-in.
     *
     * <p>Calling the registered action verifies pending bytes, rather than mocking HTTP success.
     */
    private static final class Context implements SinkWriter.Context {
        private static final long serialVersionUID = 1L;
        private transient RunnableWithException flush;
        private boolean deferred;

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }

        @Override
        public void enableDeferredTerminalWriteOutcomes() {
            deferred = true;
        }

        @Override
        public void registerFlushAction(RunnableWithException action) {
            flush = action;
        }
    }
}
