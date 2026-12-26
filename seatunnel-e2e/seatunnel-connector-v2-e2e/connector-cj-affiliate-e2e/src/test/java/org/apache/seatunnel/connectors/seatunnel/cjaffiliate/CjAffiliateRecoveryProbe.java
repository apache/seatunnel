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
package org.apache.seatunnel.connectors.seatunnel.cjaffiliate;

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
public final class CjAffiliateRecoveryProbe {
    private static final Instant CLOCK = Instant.parse("2026-11-27T12:00:00.123456789Z");
    private static final String START = "2024-02-29T00:00:00Z";
    private static final String END = "2024-03-02T00:00:00Z";

    private CjAffiliateRecoveryProbe() {}

    /**
     * Restores a serialized 32-row position or verifies that an idle state remains quiet.
     *
     * <p>The selected mode runs against the owned HTTPS peer in the same container.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("token", "synthetic-cj-fixture:+&=/%?");
        options.put("cid", "00123456");
        options.put("start_date", START);
        options.put("end_date", END);
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put("max_retries", 0);
        CjAffiliateConfig config = new CjAffiliateConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }

        Rows before = new Rows();
        CjAffiliateSplit saved;
        try (CjAffiliateReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0L).isEmpty(), "unassigned state must remain empty");
            reader.addSplits(List.of(config.newSplit(CLOCK)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() < deadline) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "exactly 32 selected rows must precede checkpoint");
            saved = roundTrip(reader.snapshotState(1L).get(0));
            require(
                    saved.row == 32
                            && saved.cursor == null
                            && saved.page == 0
                            && saved.acceptedPages == 1
                            && saved.digest != null,
                    "page and row savepoint must advance with publication");
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-cj-fixture")
                        && !encoded.contains("commission-1")
                        && !encoded.contains("synthetic-response-record"),
                "checkpoint must omit the provider records and authorization");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (CjAffiliateReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    mode.equals("resume") && after.values.size() == 1,
                    "only one exact suffix is pending");
            SeaTunnelRow row = after.values.get(0);
            require(
                    row.getArity() == 5
                            && "commission-33".equals(row.getField(0))
                            && "00123456".equals(row.getField(1))
                            && START.equals(row.getField(2))
                            && Boolean.TRUE.equals(row.getField(3))
                            && ("{\"commissionId\":\"commission-33\","
                                            + "\"advertiserId\":\"00123456\",\"postingDate\":\""
                                            + START
                                            + "\",\"original\":true,\"orderId\":\"shared-order\","
                                            + "\"publisherName\":\"synthetic-response-record\"}")
                                    .equals(row.getField(4)),
                    "all five suffix columns must survive replay");
            terminal(config, reader.snapshotState(2L).get(0));
        } catch (CjAffiliateException ex) {
            String reason = "changed before replay";
            require(
                    !mode.equals("resume") && ex.getMessage().contains(reason),
                    "changed confirmed page must block replay");
            require(after.values.isEmpty(), "invalid replay must publish no suffix");
            rejected = true;
        }
        require(rejected != mode.equals("resume"), "expected replay disposition must occur");
    }

    private static void zero(CjAffiliateConfig config, Map<String, Object> options)
            throws Exception {
        Map<String, Object> equal = new HashMap<>(options);
        equal.put("end_date", START);
        CjAffiliateConfig empty = new CjAffiliateConfig(ReadonlyConfig.fromMap(equal));
        terminal(empty, roundTrip(empty.newSplit(CLOCK)));

        Map<String, Object> moving = new HashMap<>(options);
        moving.remove("end_date");
        CjAffiliateConfig unboundedEnd = new CjAffiliateConfig(ReadonlyConfig.fromMap(moving));
        CjAffiliateSplit frozen = roundTrip(unboundedEnd.newSplit(CLOCK));
        frozen.validate(unboundedEnd);
        require(
                Instant.parse("2026-11-27T12:00:00Z").equals(frozen.upperBound),
                "the default posting bound must freeze whole seconds");
        require(
                unboundedEnd.newSplit(CLOCK.plusSeconds(60L)).upperBound.isAfter(frozen.upperBound),
                "a later clock changes only a new plan");

        Context idle = new Context();
        try (CjAffiliateReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0L).isEmpty(),
                    "unassigned EOF must stay quiet");
        }
        try (CjAffiliateReader reader = new CjAffiliateReader(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit(CLOCK)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open remains sticky");
        }
        Map<String, Object> changedValues = new HashMap<>();
        changedValues.put("token", "different-synthetic-token");
        changedValues.put("cid", "00000001");
        changedValues.put("window_days", 3);
        changedValues.put("start_date", "2024-02-29T01:00:00Z");
        changedValues.put("end_date", "2024-03-10T00:00:00Z");
        for (Map.Entry<String, Object> field : changedValues.entrySet()) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(field.getKey(), field.getValue());
            rejected(
                    new CjAffiliateConfig(ReadonlyConfig.fromMap(changed)), config.newSplit(CLOCK));
        }
        CjAffiliateSplit invalid = config.newSplit(CLOCK);
        invalid.cursor = "unconfirmed-cursor";
        rejected(config, invalid);

        CjAffiliateSource source = new CjAffiliateSource(ReadonlyConfig.fromMap(options));
        List<CjAffiliateSplit> assignments = new ArrayList<>();
        Set<Integer> registered = new HashSet<>();
        SourceSplitEnumerator.Context<CjAffiliateSplit> coordinator =
                enumeratorContext(registered, assignments);
        CjAffiliateSplit pending;
        try (SourceSplitEnumerator<CjAffiliateSplit, CjAffiliateSplit> first =
                source.createEnumerator(coordinator)) {
            first.open();
            first.run();
            require(
                    first.currentUnassignedSplitSize() == 1 && assignments.isEmpty(),
                    "unassigned scan retained");
            pending = roundTrip(first.snapshotState(0L));
        }
        registered.add(0);
        try (SourceSplitEnumerator<CjAffiliateSplit, CjAffiliateSplit> restored =
                source.restoreEnumerator(coordinator, pending)) {
            restored.open();
            restored.run();
            restored.registerReader(0);
            require(
                    assignments.size() == 1 && restored.currentUnassignedSplitSize() == 0,
                    "restored coordinator assigns once");
        }
    }

    private static CjAffiliateSplit roundTrip(CjAffiliateSplit split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (CjAffiliateSplit) input.readObject();
        }
    }

    private static void await(CjAffiliateReader reader, Rows rows, Context context)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!context.done && System.nanoTime() < deadline) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(context.done, "bounded reader must finish");
    }

    @SuppressWarnings("unchecked")
    private static SourceSplitEnumerator.Context<CjAffiliateSplit> enumeratorContext(
            Set<Integer> readers, List<CjAffiliateSplit> assignments) {
        return (SourceSplitEnumerator.Context<CjAffiliateSplit>)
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
                                    assignments.add((CjAffiliateSplit) args[1]);
                                    return null;
                                case "signalNoMoreSplits":
                                    return null;
                                default:
                                    throw new AssertionError(
                                            "Unexpected coordinator operation " + method.getName());
                            }
                        });
    }

    private static void terminal(CjAffiliateConfig config, CjAffiliateSplit split)
            throws Exception {
        Context done = new Context();
        try (CjAffiliateReader reader = opened(config, done);
                ObjectInputStream in =
                        new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            reader.addSplits(List.of((CjAffiliateSplit) in.readObject()));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(done.done && rows.values.isEmpty(), "terminal saved state needs no request");
        }
    }

    private static void rejected(CjAffiliateConfig config, CjAffiliateSplit split) {
        try (CjAffiliateReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (CjAffiliateException ex) {
            require(
                    ex.getMessage().contains("checkpoint"),
                    "checkpoint error must explain its scope");
            return;
        }
        throw new AssertionError("invalid position was accepted");
    }

    private static CjAffiliateReader opened(CjAffiliateConfig config, Context context) {
        CjAffiliateReader reader = new CjAffiliateReader(config, context);
        reader.open();
        return reader;
    }

    private static byte[] serialize(CjAffiliateSplit split) throws Exception {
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
