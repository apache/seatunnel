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
package org.apache.seatunnel.connectors.seatunnel.dockerhub;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.dockerhub.DockerHubSource.Split;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Checks serialized page positions in the packaged DockerHub reader.
 *
 * <p>These supplemental modes exercise exact 32/33 boundaries beside real Zeta savepoints.
 */
public final class DockerHubRecoveryProbe {

    private DockerHubRecoveryProbe() {}

    /**
     * Verifies the packaged reader at an exact checkpoint boundary.
     *
     * <p>The saved state contains a parent and output digests without credentials or rows.
     */
    public static void main(String[] args) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("namespace", "fixture");
        options.put("tls_trust_certificate", args[0]);
        options.put("max_attempts", 1);
        options.put("page_size", 40);
        options.put("max_pages", 1);
        DockerHubConfig config = new DockerHubConfig(ReadonlyConfig.fromMap(options));
        String mode = args[1];
        if ("zero".equals(mode)) {
            zero(config, options);
            return;
        }

        Rows before = new Rows();
        Split saved;
        try (DockerHubReader reader = opened(config, new Context())) {
            require(reader.snapshotState(0).isEmpty(), "an unassigned reader has no state");
            reader.addSplits(List.of(initial(config)));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (before.values.size() < 32 && until - System.nanoTime() > 0) {
                reader.pollNext(before);
                Thread.sleep(5L);
            }
            require(before.values.size() == 32, "one poll emits exactly 32 repository records");
            for (int i = 0; i < 32; i++) {
                exact(before.values.get(i), i);
            }
            saved = roundTrip(reader.snapshotState(1).get(0));
            require(
                    saved.page == 1 && saved.raw == 32 && saved.digest != null && !saved.finished,
                    "page number, raw offset and digest are checkpointed together");
        }
        String bytes = new String(serialize(saved), StandardCharsets.ISO_8859_1);
        require(
                !bytes.contains("repository Ω") && !bytes.contains("repo-"),
                "saved source state has no repository payload");

        Rows after = new Rows();
        Context done = new Context();
        boolean rejected = false;
        try (DockerHubReader reader = opened(config, done)) {
            reader.addSplits(List.of(saved));
            await(reader, after, done);
            require(
                    "resume".equals(mode) && after.values.size() == 1,
                    "only the suffix is published");
            exact(after.values.get(0), 32);
            terminal(config, reader.snapshotState(2).get(0));
        } catch (IOException error) {
            require(
                    mode.startsWith("changed")
                            && error.getMessage().contains("contents or continuation changed"),
                    "a changed prefix, suffix, order, or continuation invalidates the checkpoint");
            require(after.values.isEmpty(), "changed replay cannot publish a suffix");
            rejected = true;
        }
        require(rejected == mode.startsWith("changed"), "replay result matches probe mode");
    }

    private static Split initial(DockerHubConfig config) {
        return Split.initial(config.scope);
    }

    private static void exact(SeaTunnelRow row, int index) {
        String name = "repo-" + index;
        String data =
                "{\"name\":\""
                        + name
                        + "\",\"namespace\":\"fixture\","
                        + "\"description\":\"repository Ω\",\"is_private\":false,\"pull_count\":42,\"star_count\":0}";
        require(
                row.getArity() == 4
                        && ("fixture/" + name).equals(row.getField(0))
                        && "fixture".equals(row.getField(1))
                        && name.equals(row.getField(2))
                        && data.equals(row.getField(3)),
                "repository identity, namespace, name and exact raw record are retained");
    }

    private static void zero(DockerHubConfig config, Map<String, Object> options) throws Exception {
        terminal(config, Split.finished(config.scope));
        Context idle = new Context();
        try (DockerHubReader reader = opened(config, idle)) {
            reader.handleNoMoreSplits();
            reader.pollNext(new Rows());
            require(
                    idle.done && reader.snapshotState(0).isEmpty(),
                    "unassigned noMore performs no I/O");
        }
        try (DockerHubReader reader = new DockerHubReader(config, new Context(), "fixture")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(initial(config)));
            Rows rows = new Rows();
            reader.pollNext(rows);
            require(rows.values.isEmpty(), "cancel before open is sticky");
        }
        Map<String, Object> changedOptions =
                Map.of("namespace", "different", "page_size", 20, "max_pages", 3);
        for (Map.Entry<String, Object> entry : changedOptions.entrySet()) {
            Map<String, Object> altered = new HashMap<>(options);
            altered.put(entry.getKey(), entry.getValue());
            reject(new DockerHubConfig(ReadonlyConfig.fromMap(altered)), initial(config));
        }
        String hash = "d".repeat(64);
        reject(config, new Split(config.scope, 3, 0, null, false));
        reject(config, new Split(config.scope, 1, 32, "bad", false));
        reject(config, new Split(config.scope, 2, 32, hash, false));
        reject(config, new Split(config.scope, 1, 1, null, false));
        reject(config, new Split(config.scope, 1, 40, hash, false));
        reject(config, new Split(config.scope, 1, 0, null, true));
    }

    private static void terminal(DockerHubConfig config, Split split) throws Exception {
        Context done = new Context();
        Rows rows = new Rows();
        try (DockerHubReader reader = opened(config, done)) {
            reader.addSplits(List.of(roundTrip(split)));
            reader.pollNext(rows);
            require(
                    done.done && rows.values.isEmpty(),
                    "terminal restore has zero traffic and rows");
        }
    }

    private static void reject(DockerHubConfig config, Split split) {
        try (DockerHubReader reader = opened(config, new Context())) {
            reader.addSplits(List.of(split));
        } catch (IllegalArgumentException error) {
            require(
                    error.getMessage().contains("checkpoint"),
                    "bad checkpoint explains its scope or position");
            return;
        }
        throw new AssertionError("invalid checkpoint accepted");
    }

    private static DockerHubReader opened(DockerHubConfig config, Context context) {
        DockerHubReader reader = new DockerHubReader(config, context, "fixture");
        reader.open();
        return reader;
    }

    private static void await(DockerHubReader reader, Rows rows, Context done) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!done.done && System.nanoTime() < until) {
            reader.pollNext(rows);
            Thread.sleep(5);
        }
        require(done.done, "bounded scan finishes");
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
     * Collects actual connector rows under the source checkpoint lock.
     *
     * <p>The probe can verify the locked publication prefix before snapshotting.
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
