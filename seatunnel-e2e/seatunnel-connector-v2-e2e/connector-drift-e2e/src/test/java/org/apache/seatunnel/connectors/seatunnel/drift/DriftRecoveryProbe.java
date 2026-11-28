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
package org.apache.seatunnel.connectors.seatunnel.drift;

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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Checks serialized 32-of-33 publication against the packaged native resource reader.
 *
 * <p>Engine savepoints separately cover committed resource, offset and terminal transitions.
 */
public final class DriftRecoveryProbe {
    private DriftRecoveryProbe() {}

    /**
     * Verifies the packaged native reader across detached and serialized publication state.
     *
     * <p>All provider replies come from a separately programmed TLS peer, not parser mocks.
     */
    public static void main(String[] args) throws Exception {
        String mode = args[1];
        Map<String, Object> options = new HashMap<>();
        options.put("token", "synthetic-drift-key+/=");
        options.put("tls_trust_certificate", Files.readString(Path.of(args[0])));
        options.put(
                "resources",
                List.of(
                        mode.equals("cycle")
                                ? "conversations"
                                : mode.equals("budget") ? "accounts" : "users"));
        options.put("max_retries", 0);
        options.put("min_request_interval_ms", 0);
        if (mode.equals("budget")) options.put("max_pages_per_resource", 1);
        DriftConfig config = new DriftConfig(ReadonlyConfig.fromMap(options));
        if (mode.equals("zero")) {
            zero(config, options);
            return;
        }
        if (mode.equals("cycle") || mode.equals("budget")) {
            continuation(config, mode);
            return;
        }
        Rows before = new Rows();
        DriftSplit saved;
        try (DriftReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "unassigned scan has no provider progress");
            DriftSplit assigned = config.newSplit();
            List<DriftSplit> list = new ArrayList<>();
            list.add(assigned);
            reader.addSplits(list);
            list.clear();
            assigned.resourceIndex = 999;
            assigned.top.row = 17;
            DriftSplit early = reader.snapshotState(0).get(0);
            early.resourceIndex = 999;
            early.top.cursor = "outside-owned-scope";
            early.child.row = 17;
            require(
                    reader.snapshotState(0).get(0).resourceIndex == 0
                            && reader.snapshotState(0).get(0).top.cursor == null
                            && reader.snapshotState(0).get(0).child.row == 0,
                    "assignment and both nested positions are detached");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 32, "one exact unpublished suffix remains");
            for (int i = 0; i < 32; i++) exact(before.values.get(i), i + 1);
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.top.row == 32
                            && saved.top.digest != null
                            && saved.top.cursor == null
                            && saved.top.pageCount == 0
                            && saved.resourceIndex == 0
                            && saved.conversationId == null
                            && saved.child.row == 0,
                    "partial position retains complete native users page fingerprint only");
            reader.notifyCheckpointComplete(1);
        }
        String encoded = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !encoded.contains("synthetic-drift-key")
                        && !encoded.contains("synthetic-response-record")
                        && !encoded.contains("BEGIN CERTIFICATE"),
                "checkpoint contains no token records or trust material");
        Rows after = new Rows();
        Context context = new Context();
        boolean rejected = false;
        try (DriftReader reader = opened(config, context)) {
            reader.addSplits(List.of(saved));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!context.done && System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
            require(
                    mode.equals("resume") || mode.equals("reordered-object"),
                    "changed complete page cannot be accepted");
            require(
                    context.done && after.values.size() == 1,
                    "restore emits exactly the thirty-third user");
            exact(after.values.get(0), 33);
            DriftSplit finished = reader.snapshotState(2).get(0);
            require(
                    finished.resourceIndex == config.resources.size()
                            && finished.top.cursor == null
                            && finished.top.row == 0
                            && finished.top.digest == null
                            && finished.conversationId == null,
                    "completed users drop all page and parent state");
            terminal(config, finished);
        } catch (DriftException changed) {
            require(mode.startsWith("changed-"), "unexpected recovery failure");
            require(
                    changed.getMessage().contains("checkpoint page changed before replay")
                            && after.values.isEmpty(),
                    "changed emitted or unpublished user rejects before replay");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed-"), "exact recovery disposition");
    }

    private static void exact(SeaTunnelRow row, int id) {
        String raw = row.getField(3).toString();
        require(
                row.getArity() == 4
                        && "users".equals(row.getField(0))
                        && Integer.toString(id).equals(row.getField(1))
                        && row.getField(2) == null
                        && (raw.contains("\"id\":" + id + ",")
                                || raw.endsWith("\"id\":" + id + "}"))
                        && raw.contains("synthetic-response-record")
                        && row.getRowKind() == RowKind.INSERT
                        && TablePath.DEFAULT.getFullName().equals(row.getTableId()),
                "exact native users schema identity payload RowKind and table");
    }

    private static void continuation(DriftConfig config, String mode) throws Exception {
        Rows before = new Rows();
        DriftSplit saved;
        try (DriftReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(config.newSplit()));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.isEmpty() && System.nanoTime() - until < 0) {
                reader.pollNext(before);
                Thread.sleep(5);
            }
            require(before.values.size() == 1, "exact first cursor page emitted");
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.top.pageCount == 1
                            && saved.top.cursor != null
                            && saved.top.row == 0
                            && saved.top.digest == null,
                    "native cursor and bounded history persist after full page");
            reader.snapshotState(2).get(0).top.clear();
            require(
                    reader.snapshotState(3).get(0).top.pageCount == 1,
                    "snapshot mutation does not clear internal cursor history");
        }
        Rows after = new Rows();
        boolean rejected = false;
        try (DriftReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(saved));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (System.nanoTime() - until < 0) {
                reader.pollNext(after);
                Thread.sleep(5);
            }
        } catch (DriftException bounded) {
            require(
                    bounded.getMessage()
                                    .contains(
                                            mode.equals("cycle")
                                                    ? "continuation cursor repeats"
                                                    : "max_pages_per_resource")
                            && after.values.isEmpty(),
                    "restored cursor history or exhausted budget rejects before new rows");
            rejected = true;
        }
        require(rejected, "restored traversal cannot bypass bounded progress");
    }

    private static void zero(DriftConfig config, Map<String, Object> options) throws Exception {
        DriftSplit complete = config.newSplit();
        complete.resourceIndex = config.resources.size();
        terminal(config, complete);
        Rows rows = new Rows();
        Context context = new Context();
        try (DriftReader reader = opened(config, context)) {
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty() && reader.snapshotState(0).isEmpty(),
                    "unassigned completion opens no HTTPS");
        }
        try (DriftReader reader = opened(config, new Context())) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(config.newSplit()));
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "pre-cancel remains quiescent after assignment");
        }
        for (String key :
                List.of(
                        "token",
                        "resources",
                        "account_page_size",
                        "conversation_page_size",
                        "contact_email")) {
            Map<String, Object> changed = new HashMap<>(options);
            changed.put(
                    key,
                    key.equals("resources")
                            ? List.of("accounts")
                            : key.endsWith("page_size")
                                    ? 20
                                    : key.equals("contact_email")
                                            ? "other@example.invalid"
                                            : "other-synthetic-key");
            DriftConfig other = new DriftConfig(ReadonlyConfig.fromMap(changed));
            boolean rejected = false;
            try (DriftReader reader = opened(other, new Context())) {
                try {
                    reader.addSplits(List.of(config.newSplit()));
                } catch (IllegalArgumentException mismatch) {
                    require(mismatch.getMessage().contains("checkpoint"), "scope diagnosis");
                    rejected = true;
                }
            }
            require(
                    rejected,
                    "changed token resource email or native page scope rejects before network");
        }
        Map<String, Object> contactOptions = new HashMap<>(options);
        contactOptions.put("resources", List.of("contacts"));
        contactOptions.put("contact_email", "first@example.invalid");
        DriftConfig originalContacts = new DriftConfig(ReadonlyConfig.fromMap(contactOptions));
        contactOptions.put("contact_email", "second@example.invalid");
        DriftConfig changedContacts = new DriftConfig(ReadonlyConfig.fromMap(contactOptions));
        boolean scopeRejected = false;
        try (DriftReader reader = opened(changedContacts, new Context())) {
            try {
                reader.addSplits(List.of(originalContacts.newSplit()));
            } catch (IllegalArgumentException mismatch) {
                scopeRejected = true;
            }
        }
        require(scopeRejected, "email changes reject only in the selected native contact scope");
        DriftSplit bad = config.newSplit();
        bad.top.row = 1;
        boolean rejected = false;
        try (DriftReader reader = opened(config, new Context())) {
            try {
                reader.addSplits(List.of(bad));
            } catch (IllegalArgumentException mismatch) {
                rejected = true;
            }
        }
        require(rejected, "row without complete fingerprint is invalid");
    }

    private static void terminal(DriftConfig config, DriftSplit state) throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (DriftReader reader = opened(config, context)) {
            reader.addSplits(List.of(roundTrip(state)));
            reader.pollNext(rows);
            require(
                    context.done && rows.values.isEmpty(),
                    "terminal restore performs zero authenticated requests");
        }
    }

    private static DriftReader opened(DriftConfig config, Context context) {
        DriftReader reader = new DriftReader(config, context);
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
