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
package org.apache.seatunnel.connectors.seatunnel.databrickslakehouse;

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseApi.Statement;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.Batch;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.File;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Finalizes the files of acknowledged sink checkpoints in deterministic order.
 *
 * <p>Each staged transaction uses a durable SQL intent, confirmed statement ID, and success marker
 * before the owned data file can be purged.
 */
final class LakehouseCommitter implements SinkAggregatedCommitter<Batch, Batch> {
    private static final long serialVersionUID = 1L;
    private static final int JOURNAL_BYTES = 1024;
    private static final Comparator<File> ORDER =
            Comparator.comparingInt((File file) -> file.writer)
                    .thenComparingLong(file -> file.sequence);

    private final LakehouseConfig config;
    private final LakehouseSchema schema;
    private final String scope;
    private transient LakehouseApi api;
    private transient LakehouseSql sql;
    private transient boolean targetReady;
    private transient volatile String awaitingStatement;

    LakehouseCommitter(LakehouseConfig config, LakehouseSchema schema) {
        this.config = config;
        this.schema = schema;
        scope = config.scope(schema.scopeLayout);
    }

    @Override
    public void init() {
        if (api != null) {
            api.close();
        }
        api = null;
        targetReady = false;
        awaitingStatement = null;
    }

    /**
     * Aggregates immutable writer files while preserving each writer's original sequence.
     *
     * <p>Merge uses a single writer, so this is also the total source operation order.
     */
    @Override
    public Batch combine(List<Batch> commits) {
        List<File> files = new ArrayList<>();
        for (Batch batch : commits) {
            if (batch != null) {
                if (!scope.equals(batch.scope)) {
                    throw new IllegalArgumentException("Databricks Lakehouse commit scope changed");
                }
                files.addAll(batch.files);
            }
        }
        files.sort(ORDER);
        return new Batch(scope, files);
    }

    /**
     * Publishes acknowledged files in checkpoint order and reconciles earlier attempts.
     *
     * <p>A workspace failure stops the sequence before any later CDC file is submitted.
     */
    @Override
    public List<Batch> commit(List<Batch> commits) throws IOException {
        List<File> ordered = new ArrayList<>();
        for (Batch batch : commits) {
            if (batch == null || !scope.equals(batch.scope)) {
                throw new LakehouseException("invalid restored commit scope");
            }
            for (File file : batch.files) {
                validate(file);
                ordered.add(file);
            }
        }
        ordered.sort(ORDER);
        File previous = null;
        for (File file : ordered) {
            if (previous != null
                    && ORDER.compare(previous, file) == 0
                    && !previous.fingerprint(scope).equals(file.fingerprint(scope))) {
                throw new LakehouseException("conflicting staged file order");
            }
            previous = file;
        }
        for (File file : ordered) {
            if (api == null) {
                api = new LakehouseApi(config);
                sql = new LakehouseSql(config, schema);
                targetReady = false;
            }
            commitFile(file, api.deadline());
        }
        return List.of();
    }

    private void commitFile(File file, long deadline) throws IOException {
        String identity = LakehouseWrite.identity(config, scope, file.writer, file.sequence);
        String data = identity + ".json";
        String fingerprint = file.fingerprint(scope);
        byte[] done = api.getFile(identity + ".done", JOURNAL_BYTES, deadline);
        if (done != null) {
            if (!("v1\n" + fingerprint).equals(text(done))) {
                throw new LakehouseException(
                        "completed journal differs from the restored file manifest");
            }
            purge(file, data, deadline);
            return;
        }

        byte[] confirmed = api.getFile(identity + ".statement", JOURNAL_BYTES, deadline);
        Statement statement;
        if (confirmed != null) {
            statement = api.poll(markerValue(confirmed, fingerprint), deadline);
        } else {
            byte[] intent = api.getFile(identity + ".intent", JOURNAL_BYTES, deadline);
            if (intent != null) {
                markerValue(intent, fingerprint);
                throw new LakehouseException(
                        "SQL submission outcome is unknown for "
                                + identity
                                + "; reconcile the existing statement before replay");
            }
            verify(file, data, deadline, false);
            ensureTarget(deadline);
            byte[] attempt = encoded("v1\n" + fingerprint + "\n" + UUID.randomUUID());
            api.putFile(identity + ".intent", attempt, deadline);
            try {
                statement = api.submit(sql.write(data, identity), deadline);
            } catch (IOException ex) {
                throw new LakehouseException(
                        "SQL submission outcome is unconfirmed for "
                                + identity
                                + ": "
                                + ex.getMessage());
            }
            try {
                api.putFile(
                        identity + ".statement",
                        encoded("v1\n" + fingerprint + "\n" + statement.id),
                        deadline);
            } catch (IOException ex) {
                throw new LakehouseException(
                        "cannot save confirmed SQL statement " + statement.id + " for " + identity);
            }
        }

        await(statement, deadline);
        api.putFile(identity + ".done", encoded("v1\n" + fingerprint), deadline);
        purge(file, data, deadline);
    }

    private void ensureTarget(long deadline) throws IOException {
        if (config.create && !targetReady) {
            await(api.submit(sql.createTable(), deadline), deadline);
            targetReady = true;
        }
    }

    private void await(Statement statement, long deadline) throws IOException {
        if (statement.inProgress()) {
            awaitingStatement = statement.id;
        }
        try {
            api.await(statement, deadline);
        } catch (IOException ex) {
            if (statement.inProgress()
                    && deadline - System.nanoTime()
                            <= TimeUnit.MILLISECONDS.toNanos(config.pollInterval)) {
                api.cancel(statement.id);
            }
            throw ex;
        } finally {
            awaitingStatement = null;
        }
    }

    private void purge(File file, String name, long deadline) throws IOException {
        if (config.purge && verify(file, name, deadline, true)) {
            api.deleteFile(name, deadline);
        }
    }

    private boolean verify(File file, String name, long deadline, boolean mayBeAbsent)
            throws IOException {
        byte[] bytes = api.getFile(name, file.size, deadline);
        if (bytes == null && mayBeAbsent) {
            return false;
        }
        if (bytes == null
                || bytes.length != file.size
                || !file.digest.equals(LakehouseConfig.hash(bytes))) {
            throw new LakehouseException("owned staged data differs from its commit manifest");
        }
        return true;
    }

    private void validate(File file) throws LakehouseException {
        if (file == null
                || file.writer < 0
                || file.writer >= 10000
                || config.merge && file.writer != 0
                || file.sequence < 0
                || file.rows < 1
                || file.rows > config.rows
                || file.size < 1
                || file.size > config.bytes
                || !LakehouseConfig.hashValue(file.digest)) {
            throw new LakehouseException("invalid staged commit manifest");
        }
    }

    private static String markerValue(byte[] bytes, String fingerprint) throws LakehouseException {
        String[] parts = text(bytes).split("\n", -1);
        if (parts.length != 3
                || !"v1".equals(parts[0])
                || !fingerprint.equals(parts[1])
                || !LakehouseApi.validStatementId(parts[2])) {
            throw new LakehouseException("owned SQL journal does not match the file manifest");
        }
        return parts[2];
    }

    private static String text(byte[] bytes) {
        return new String(bytes, StandardCharsets.US_ASCII);
    }

    private static byte[] encoded(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }

    @Override
    public void abort(List<Batch> commits) {
        // An abort must not erase staged files or an uncertain remote SQL outcome.
    }

    /**
     * Stops local I/O and requests cancellation only for the currently known workspace statement.
     *
     * <p>The durable journal remains authoritative if cancellation races with completion.
     */
    @Override
    public void close() {
        if (api != null) {
            api.close();
        }
        String current = awaitingStatement;
        if (current != null && !Thread.currentThread().isInterrupted()) {
            try (LakehouseApi cancellation = new LakehouseApi(config)) {
                cancellation.cancel(current);
            }
        }
    }
}
