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
package org.apache.seatunnel.connectors.seatunnel.criteomarketing;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Probes real HTTPS recovery using the connector JAR loaded inside the test container.
 *
 * <p>These supplemental reader checks complement the real Zeta savepoint jobs.
 */
public final class CriteoRecoveryProbe {

    private CriteoRecoveryProbe() {}

    /**
     * Restores a round-tripped row boundary or checks pre-assignment and terminal state.
     *
     * <p>The packaged reader reaches only the synthetic HTTPS peer in its container.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("access_key", "synthetic-criteo-app:+&=/%?");
        options.put("client_secret", "synthetic-criteo-secret:+&=/%?");
        options.put("resources", List.of("adsets"));
        options.put("request_interval_ms", 0);
        options.put("max_retries", 0);
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        CriteoConfig config = new CriteoConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            verifyQuietLifecycle(config, options);
            return;
        }

        Rows before = new Rows();
        CriteoSplit saved;
        try (CriteoReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0L).isEmpty(), "unassigned state must remain empty");
            reader.addSplits(List.of(config.newSplit(Instant.now())));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() < deadline) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "exactly 32 records must precede the checkpoint");
            saved = roundTrip(reader.snapshotState(1L).get(0));
            require(
                    saved.row == 32 && saved.digest != null && saved.from == null,
                    "the checkpoint must preserve the exact next adset row");
            for (int i = 0; i < 32; i++) {
                require(
                        Integer.toString(i + 1).equals(before.values.get(i).getField(1)),
                        "prefix identity must preserve provider order");
            }
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-criteo") && !encoded.contains("record-1"),
                "the checkpoint must omit the response records and all credentials");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (CriteoReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    mode.equals("resume") && after.values.size() == 1,
                    "only one exact suffix is pending after recovery");
            SeaTunnelRow row = after.values.get(0);
            require(
                    row.getArity() == 4
                            && "adsets".equals(row.getField(0))
                            && "33".equals(row.getField(1))
                            && row.getField(2) == null
                            && row.getField(3).toString().contains("\"name\":\"record-33\""),
                    "all output columns must be preserved");
            terminal(config, reader.snapshotState(2L).get(0));
        } catch (CriteoException ex) {
            require(
                    !mode.equals("resume") && ex.getMessage().contains("changed before replay"),
                    "changed accepted response must block recovery");
            require(after.values.isEmpty(), "invalid recovery must publish no suffix");
            rejected = true;
        }
        require(rejected != mode.equals("resume"), "unexpected replay disposition");
    }

    private static void verifyQuietLifecycle(CriteoConfig config, Map<String, Object> options)
            throws Exception {
        CriteoSplit initial = config.newSplit(Instant.now());
        CriteoSplit finished = initial.copy();
        finished.advance(config);
        terminal(config, roundTrip(finished));
        Context idle = new Context();
        try (CriteoReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0L).isEmpty(),
                    "empty reader checkpoint must remain empty");
        }
        try (CriteoReader reader = new CriteoReader(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(initial));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancellation before open must stay effective");
        }
        Map<String, Object> changes =
                Map.of(
                        "access_key",
                        "different-test-client",
                        "advertiser_ids",
                        List.of("101"),
                        "max_rows_per_response",
                        512);
        for (Map.Entry<String, Object> option : changes.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(option.getKey(), option.getValue());
            rejected(new CriteoConfig(ReadonlyConfig.fromMap(changed)), initial);
        }
        CriteoSplit invalid = initial.copy();
        invalid.row = 1;
        rejected(config, invalid);

        LocalDate expected = LocalDate.now(ZoneOffset.UTC);
        Map<String, Object> report = new HashMap<>(options);
        report.put("resources", List.of("ad_spend_daily"));
        report.put("currency", "USD");
        report.put("start_date", expected.minusDays(2).toString());
        CriteoConfig reportConfig = new CriteoConfig(ReadonlyConfig.fromMap(report));
        CriteoSplit reportState =
                roundTrip(reportConfig.newSplit(expected.atStartOfDay(ZoneOffset.UTC).toInstant()));
        reportState.validate(reportConfig);
        require(
                reportState.windowEnd.equals(expected)
                        && reportState.from.equals(expected.minusDays(2)),
                "omitted end must freeze on the UTC enumeration day");

        CriteoMarketingSource source = new CriteoMarketingSource(ReadonlyConfig.fromMap(options));
        List<CriteoSplit> assignments = new ArrayList<>();
        Set<Integer> registered = new HashSet<>();
        SourceSplitEnumerator.Context<CriteoSplit> coordinator =
                enumeratorContext(registered, assignments);
        CriteoSplit pending;
        try (SourceSplitEnumerator<CriteoSplit, CriteoSplit> first =
                source.createEnumerator(coordinator)) {
            first.open();
            first.run();
            require(
                    first.currentUnassignedSplitSize() == 1 && assignments.isEmpty(),
                    "the unassigned scan must be retained");
            pending = roundTrip(first.snapshotState(0L));
        }
        registered.add(0);
        try (SourceSplitEnumerator<CriteoSplit, CriteoSplit> restored =
                source.restoreEnumerator(coordinator, pending)) {
            restored.open();
            restored.run();
            restored.registerReader(0);
            require(
                    assignments.size() == 1 && restored.currentUnassignedSplitSize() == 0,
                    "a restored coordinator must assign exactly once");
        }
    }

    private static CriteoSplit roundTrip(CriteoSplit split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (CriteoSplit) input.readObject();
        }
    }

    private static void await(CriteoReader reader, Rows rows, Context context) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!context.done && System.nanoTime() < deadline) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(context.done, "bounded reader must finish");
    }

    @SuppressWarnings("unchecked")
    private static SourceSplitEnumerator.Context<CriteoSplit> enumeratorContext(
            Set<Integer> readers, List<CriteoSplit> assignments) {
        return (SourceSplitEnumerator.Context<CriteoSplit>)
                Proxy.newProxyInstance(
                        SourceSplitEnumerator.Context.class.getClassLoader(),
                        new Class<?>[] {SourceSplitEnumerator.Context.class},
                        (proxy, method, args) -> {
                            switch (method.getName()) {
                                case "currentParallelism":
                                    return 1;
                                case "registeredReaders":
                                    return readers;
                                case "assignSplit":
                                    assignments.add((CriteoSplit) args[1]);
                                    return null;
                                case "signalNoMoreSplits":
                                    return null;
                                default:
                                    throw new AssertionError(
                                            "Unexpected coordinator operation " + method.getName());
                            }
                        });
    }

    private static void terminal(CriteoConfig config, CriteoSplit split) throws Exception {
        Context done = new Context();
        try (CriteoReader reader = opened(config, done);
                ObjectInputStream in =
                        new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            reader.addSplits(List.of((CriteoSplit) in.readObject()));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(done.done && rows.values.isEmpty(), "terminal saved state needs no request");
        }
    }

    private static void rejected(CriteoConfig config, CriteoSplit split) {
        try (CriteoReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (CriteoException ex) {
            require(
                    ex.getMessage().contains("checkpoint"),
                    "checkpoint error must explain its scope");
            return;
        }
        throw new AssertionError("invalid position was accepted");
    }

    private static CriteoReader opened(CriteoConfig config, Context context) {
        CriteoReader reader = new CriteoReader(config, context);
        reader.open();
        return reader;
    }

    private static byte[] serialize(CriteoSplit split) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(split);
        }
        return bytes.toByteArray();
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    /**
     * Collects actual connector rows while providing the same checkpoint lock as an engine task.
     */
    private static final class Rows implements Collector<SeaTunnelRow> {
        private final Object lock = new Object();
        private final List<SeaTunnelRow> values = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow row) {
            values.add(row);
        }

        @Override
        public Object getCheckpointLock() {
            return lock;
        }
    }

    /**
     * Records bounded completion from the real packaged reader without mocking its state.
     *
     * <p>The probe supplies no metrics service or enumerator-side behavior.
     */
    private static final class Context implements SourceReader.Context {
        private boolean done;

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.BOUNDED;
        }

        @Override
        public void signalNoMoreElement() {
            done = true;
        }

        @Override
        public void sendSplitRequest() {}

        @Override
        public void sendSourceEventToEnumerator(SourceEvent event) {}

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }
    }
}
