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
package org.apache.seatunnel.connectors.seatunnel.deputy;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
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
import java.util.concurrent.TimeUnit;

/**
 * Verifies immutable split ownership, exact 32-of-33 replay and query budget exhaustion.
 *
 * <p>The companion IT supplies native HTTPS fixtures and separate actual engine savepoints.
 */
public final class DeputyRecoveryProbe {
    private DeputyRecoveryProbe() {}

    /**
     * Restores the exact unpublished suffix or rejects changed complete-page input.
     *
     * <p>No original record body or bearer credential is retained in the checkpoint.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("base_url", "https://e2e.au.deputy.com");
        options.put("token", "synthetic-deputy-token+/=");
        options.put("tls_trust_certificate", args[0]);
        options.put("resources", List.of(mode.equals("budget") ? "locations" : "employees"));
        options.put("max_retries", 0);
        options.put("max_pages_per_resource", mode.equals("budget") ? 1 : 100);
        DeputyConfig config = new DeputyConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        Context context = new Context();
        Rows before = new Rows();
        DeputySplit saved;
        try (DeputyReader reader = opened(config, context)) {
            require(
                    reader.snapshotState(0).isEmpty(),
                    "unassigned reader does not invent network work");
            DeputySplit assigned = config.newSplit();
            reader.addSplits(List.of(assigned));
            assigned.resourceIndex = config.resources.size();
            DeputySplit earlier = reader.snapshotState(0).get(0);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "first publication ends on the 32-row boundary");
            require(
                    earlier.row == 0 && earlier.resourceIndex == 0,
                    "detached snapshot cannot mutate with live progress");
            for (int i = 0; i < 32; i++)
                exact(before.values.get(i), i, mode.equals("budget") ? "locations" : "employees");
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.row == 32
                            && saved.digest != null
                            && saved.afterId == null
                            && saved.pageCount == 0,
                    "partial state keeps original full page and pre-query cursor");
            if (mode.equals("budget")) {
                boolean rejected = false;
                until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                try {
                    while (!context.done && System.nanoTime() - until < 0) {
                        reader.pollNext(before);
                        Thread.sleep(5);
                    }
                } catch (DeputyException expected) {
                    require(
                            expected.getMessage().contains("max_pages_per_resource"),
                            "page budget failure context");
                    rejected = true;
                }
                require(
                        rejected && before.values.size() == 33 && !context.done,
                        "positive short query page still requires an empty terminal read and cannot bypass its budget");
                for (int i = 0; i < 33; i++) exact(before.values.get(i), i, "locations");
                return;
            }
        }
        String serialized = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !serialized.contains("synthetic-deputy-token")
                        && !serialized.contains("synthetic-response-record"),
                "state omits bearer and native payload");
        Context done = new Context();
        Rows after = new Rows();
        boolean rejected = false;
        try (DeputyReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!done.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(
                    mode.equals("resume") && done.done && after.values.size() == 1,
                    "only the retained final row is replayed");
            exact(after.values.get(0), 32, "employees");
            terminal(config, reader.snapshotState(2).get(0));
        } catch (DeputyException failure) {
            require(
                    mode.startsWith("changed-")
                            && failure.getMessage()
                                    .contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed prefix or suffix is rejected before publication");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed-"), "exact page replay disposition");
    }

    private static void exact(SeaTunnelRow row, int id, String resource) {
        require(
                row.getArity() == 3
                        && resource.equals(row.getField(0))
                        && Integer.toString(id).equals(row.getField(1))
                        && row.getField(2).toString().contains("synthetic-response-record")
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "native resource, exact Id, full record and RowKind");
    }

    private static void zero(DeputyConfig config, Map<String, Object> options) throws Exception {
        DeputySplit completed = config.newSplit();
        completed.resourceIndex = config.resources.size();
        terminal(config, completed);
        for (int index : List.of(0, 1)) {
            Context context = new Context(index);
            Rows rows = new Rows();
            try (DeputyReader reader = opened(config, context)) {
                reader.handleNoMoreSplits();
                reader.pollNext(rows);
                require(
                        context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                        "idle and unassigned completion has no authenticated traffic");
            }
        }
        try (DeputyReader reader = new DeputyReader(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit()));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel-before-open is sticky");
        }
        for (String key : List.of("token", "base_url", "resources", "page_size")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("resources")
                            ? List.of("award_lists")
                            : key.equals("page_size")
                                    ? 1
                                    : key.equals("base_url")
                                            ? "https://other.au.deputy.com"
                                            : "other-synthetic-token");
            DeputyConfig other = new DeputyConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (DeputyReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(config.newSplit()));
                } catch (IllegalArgumentException failure) {
                    require(failure.getMessage().contains("checkpoint"), "scope change diagnostic");
                    rejected = true;
                }
            }
            require(rejected, "changed personal identity or traversal cannot restore old state");
        }
    }

    private static void terminal(DeputyConfig config, DeputySplit split) throws Exception {
        Context context = new Context();
        Rows rows = new Rows();
        try (DeputyReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore avoids new reads and duplicates");
        }
    }

    private static DeputyReader opened(DeputyConfig config, Context context) {
        DeputyReader reader = new DeputyReader(config, context);
        reader.open();
        return reader;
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
