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
package org.apache.seatunnel.connectors.seatunnel.curve;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Verifies serialized aggregate publication and coordinator recovery with packaged source classes.
 *
 * <p>Actual engine savepoints cover the in-flight and terminal lifecycle in the companion IT.
 */
public final class CurveRecoveryProbe {
    private CurveRecoveryProbe() {}

    /**
     * Exercises native HTTPS output or zero-traffic state recovery inside the CI container.
     *
     * <p>No provider parser or HTTP helper is imported into expected-result construction.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("tls_trust_certificate", args[0]);
        options.put("max_retries", 0);
        CurveConfig config = new CurveConfig(ReadonlyConfig.fromMap(options));
        if (args[1].equals("zero")) {
            zero(config, options);
            return;
        }
        require(args[1].equals("publish"), "known probe mode");
        CurveSplit detached, terminal;
        Rows rows = new Rows();
        Context context = new Context();
        try (CurveReader reader = opened(config, context)) {
            require(reader.snapshotState(0).isEmpty(), "unassigned position has no HTTPS work");
            CurveSplit assigned = config.newSplit();
            reader.addSplits(List.of(assigned));
            assigned.complete();
            detached = reader.snapshotState(1).get(0);
            require(!detached.finished(), "assignment is detached from coordinator mutations");
            await(reader, rows, context);
            require(rows.values.size() == 1, "one native aggregate rather than flattened points");
            SeaTunnelRow row = rows.values.get(0);
            require(
                    row.getArity() == 3
                            && "curve-finance".equals(row.getField(0))
                            && "Plume Mainnet".equals(row.getField(1))
                            && row.getRowKind() == RowKind.INSERT
                            && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                    "schema, identity and row kind");
            require(
                    row.getField(2).toString().contains("1.2300e+02")
                            && row.getField(2).toString().contains("1e-1000"),
                    "native number spelling survives parsing");
            require(
                    !detached.finished(),
                    "earlier checkpoint cannot advance when the live reader completes");
            terminal = roundTrip(reader.snapshotState(2).get(0));
            require(
                    terminal.finished(),
                    "publication and terminal progress share one checkpoint lock");
        }
        String state = new String(serialize(terminal), StandardCharsets.ISO_8859_1);
        require(
                !state.contains("synthetic-curve-key") && !state.contains("totalLiquidityUSD"),
                "state retains neither key nor response payload");
        terminal(config, terminal);
        coordinator(config, terminal, options);
    }

    private static void zero(CurveConfig config, Map<String, Object> options) throws Exception {
        CurveSplit done = config.newSplit();
        done.complete();
        terminal(config, done);
        for (int index : List.of(0, 1)) {
            Context context = new Context(index);
            Rows rows = new Rows();
            try (CurveReader reader = opened(config, context)) {
                reader.handleNoMoreSplits();
                reader.pollNext(rows);
                require(
                        context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                        "idle and unassigned readers finish without HTTPS");
            }
        }
        Context canceled = new Context();
        Rows empty = new Rows();
        try (CurveReader reader = new CurveReader(config, canceled)) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit()));
            reader.pollNext(empty);
            require(empty.values.isEmpty(), "cancellation before open cannot restart a worker");
        }
        Map<String, Object> changed = new HashMap<>(options);
        changed.put("access_key", "synthetic-curve-key+/=");
        CurveConfig pro = new CurveConfig(ReadonlyConfig.fromMap(changed));
        expectRejected(
                () -> {
                    try (CurveReader reader = opened(pro, new Context())) {
                        reader.addSplits(List.of(config.newSplit()));
                    }
                },
                "scope changed");
        expectRejected(
                () -> {
                    try (CurveReader reader = opened(config, new Context(1))) {
                        reader.addSplits(List.of(config.newSplit()));
                    }
                },
                "split assignment");
        coordinator(config, done, options);
    }

    private static void coordinator(
            CurveConfig config, CurveSplit finished, Map<String, Object> options) throws Exception {
        CurveSource source = new CurveSource(ReadonlyConfig.fromMap(options));
        Assignments initial = new Assignments();
        CurveSplit fallback;
        try (SourceSplitEnumerator<CurveSplit, CurveSplit> enumerator =
                source.createEnumerator(initial)) {
            enumerator.open();
            enumerator.registerReader(0);
            require(initial.assigned.isEmpty(), "registration before run does not dispatch early");
            fallback = roundTrip(enumerator.snapshotState(0));
            enumerator.run();
            require(
                    initial.assigned.size() == 1
                            && !initial.assigned.get(0).finished()
                            && initial.idle == 1,
                    "one active reader and one idle signal");
            require(enumerator.currentUnassignedSplitSize() == 0, "active assignment is recorded");
            enumerator.addSplitsBack(List.of(finished), 0);
            require(
                    initial.assigned.size() == 2 && initial.assigned.get(1).finished(),
                    "late recovered reader position supersedes initial fallback");
        }
        require(!fallback.finished(), "saved coordinator fallback is independent");
        Assignments restored = new Assignments();
        try (SourceSplitEnumerator<CurveSplit, CurveSplit> enumerator =
                source.restoreEnumerator(restored, fallback)) {
            enumerator.open();
            enumerator.addSplitsBack(List.of(finished), 0);
            enumerator.registerReader(0);
            enumerator.run();
            require(
                    restored.assigned.size() == 1 && restored.assigned.get(0).finished(),
                    "early recovered position is assigned on run");
        }
        Map<String, Object> other = new HashMap<>(options);
        other.put("access_key", "other-synthetic-key");
        expectRejected(
                () ->
                        new CurveSource(ReadonlyConfig.fromMap(other))
                                .restoreEnumerator(new Assignments(), fallback),
                "scope changed");
    }

    private static void terminal(CurveConfig config, CurveSplit split) throws Exception {
        Context context = new Context();
        Rows rows = new Rows();
        try (CurveReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore emits no row and performs no request");
        }
    }

    private static CurveReader opened(CurveConfig config, Context context) {
        CurveReader reader = new CurveReader(config, context);
        reader.open();
        return reader;
    }

    private static void await(CurveReader reader, Rows rows, Context context) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!context.done && System.nanoTime() - end < 0) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(context.done, "bounded native aggregate completes");
    }

    private static void expectRejected(Checked task, String reason) throws Exception {
        try {
            task.run();
        } catch (CurveException failure) {
            require(failure.getMessage().contains(reason), failure.getMessage());
            return;
        }
        throw new AssertionError("invalid restored assignment accepted");
    }

    /**
     * Allows only behavior-level failure assertions against public reader lifecycle calls.
     *
     * <p>Assertions never inspect private source state through reflection.
     */
    private interface Checked {
        void run() throws Exception;
    }

    /**
     * Records coordinator assignments using the actual enumerator context contract.
     *
     * <p>The snapshot tests cover both early and late engine-returned reader positions.
     */
    private static final class Assignments implements SourceSplitEnumerator.Context<CurveSplit> {
        final List<CurveSplit> assigned = new ArrayList<>();
        int idle;

        @Override
        public int currentParallelism() {
            return 2;
        }

        @Override
        public Set<Integer> registeredReaders() {
            return Set.of(0, 1);
        }

        @Override
        public void assignSplit(int subtask, List<CurveSplit> splits) {
            require(subtask == 0, "only subtask zero receives provider work");
            assigned.addAll(splits);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            require(subtask == 1, "only inactive subtask finishes without assignment");
            idle++;
        }

        @Override
        public void sendEventToSourceReader(int subtask, SourceEvent event) {}

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }
    }

    private static byte[] serialize(Object value) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(value);
        }
        return bytes.toByteArray();
    }

    @SuppressWarnings("unchecked")
    private static <T> T roundTrip(T value) throws Exception {
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(serialize(value)))) {
            return (T) in.readObject();
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    /**
     * Collects native rows under the same publication lock as an engine task.
     *
     * <p>The probe observes the packaged reader rather than duplicating its page algorithm.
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
        private final int index;

        Context() {
            this(0);
        }

        Context(int index) {
            this.index = index;
        }

        @Override
        public int getIndexOfSubtask() {
            return index;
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
