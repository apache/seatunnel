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

package org.apache.seatunnel.connectors.seatunnel.appsflyer;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.appsflyer.AppsFlyerSource.Cursor;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Runs inside the engine container so a real reader can retrieve the scripted HTTPS reports.
 * Stopping after a single nonempty poll makes the partial checkpoint deterministic.
 */
public final class AppsFlyerReplayProbe implements Collector<SeaTunnelRow> {
    private final List<SeaTunnelRow> rows = new ArrayList<>();

    /**
     * The first poll fills the reader's 64-row batch. The next row belongs to the restored reader.
     * Replay the same serialized checkpoint against a reordered report to verify rejection.
     */
    public static void main(String[] args) throws Exception {
        AppsFlyerConfig config =
                new AppsFlyerConfig(
                        ReadonlyConfig.fromMap(
                                Map.of(
                                        "api_url",
                                        args[0],
                                        "token",
                                        args[1],
                                        "app_id",
                                        args[2],
                                        "timezone",
                                        args[3],
                                        "start_date",
                                        args[4],
                                        "end_date",
                                        args[5],
                                        "resources",
                                        List.of("in_app_events"))));
        AppsFlyerReplayProbe output = new AppsFlyerReplayProbe();
        Cursor initial =
                new Cursor(
                        config.fingerprint, AppsFlyerWindow.plan(config, Instant.now()), 0, null);
        Cursor saved = output.readBatch(config, initial);
        if (saved.row != 64 || saved.digest == null || output.rows.size() != 64) {
            throw new AssertionError("Expected a partial checkpoint at row 64");
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream stream = new ObjectOutputStream(bytes)) {
            stream.writeObject(saved);
        }
        Cursor complete = output.readBatch(config, restore(bytes));
        if (!complete.windows.isEmpty() || output.rows.size() != 65) {
            throw new AssertionError("Expected exactly one remaining row and a finished window");
        }
        ObjectMapper mapper = new ObjectMapper();
        for (int i = 0; i < output.rows.size(); i++) {
            String json = (String) output.rows.get(i).getField(4);
            if (!("event-" + i).equals(mapper.readTree(json).path("event_name").asText())) {
                throw new AssertionError("Unexpected event at position " + i);
            }
        }
        AppsFlyerReplayProbe reordered = new AppsFlyerReplayProbe();
        try {
            reordered.readBatch(config, restore(bytes));
            throw new AssertionError("Reordered report was accepted");
        } catch (AppsFlyerHttp.SafeFailure expected) {
            if (!expected.getMessage().contains("changed since the checkpoint")
                    || !reordered.rows.isEmpty()) {
                throw expected;
            }
        }
    }

    @Override
    public void collect(SeaTunnelRow row) {
        rows.add(row);
    }

    @Override
    public Object getCheckpointLock() {
        return this;
    }

    private static Cursor restore(ByteArrayOutputStream bytes)
            throws IOException, ClassNotFoundException {
        try (ObjectInputStream stream =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (Cursor) stream.readObject();
        }
    }

    /**
     * Poll through asynchronous acquisition and capture progress before the next nonempty batch. An
     * end-of-input signal before the first row is unexpected for all three scripted responses.
     */
    private Cursor readBatch(AppsFlyerConfig config, Cursor cursor) throws Exception {
        SourceReader.Context context =
                (SourceReader.Context)
                        Proxy.newProxyInstance(
                                SourceReader.Context.class.getClassLoader(),
                                new Class<?>[] {SourceReader.Context.class},
                                (proxy, method, args) -> {
                                    throw new AssertionError(
                                            "Unexpected context call before output: "
                                                    + method.getName());
                                });
        int before = rows.size();
        try (AppsFlyerReader reader = new AppsFlyerReader(config, context, "fixture")) {
            reader.open();
            reader.addSplits(List.of(cursor));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (rows.size() == before) {
                reader.pollNext(this);
                if (rows.size() == before) {
                    if (System.nanoTime() - deadline >= 0) {
                        throw new AssertionError("Timed out waiting for the scripted report");
                    }
                    Thread.sleep(10);
                }
            }
            return reader.snapshotState(1L).get(0);
        }
    }
}
