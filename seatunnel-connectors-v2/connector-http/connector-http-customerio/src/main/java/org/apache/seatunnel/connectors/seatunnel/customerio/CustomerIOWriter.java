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

package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.common.error.RowErrorCollector;
import org.apache.seatunnel.api.common.error.RowErrorEvent;
import org.apache.seatunnel.api.common.error.RowErrorPhase;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOHttp.Reply;
import org.apache.seatunnel.format.json.JsonSerializationSchema;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Writes finite Track API batches and correlates provider row outcomes with their original order.
 *
 * <p>Track accepts rows before SeaTunnel can complete a checkpoint. A request with unknown or
 * partial outcome is never resubmitted by this writer.
 */
final class CustomerIOWriter implements SinkWriter<SeaTunnelRow, Void, Void> {
    private static final int ENTITY_BYTES = 32000;
    private static final int BATCH_BYTES = 500000;
    private static final byte[] PREFIX = "{\"batch\":[".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] SUFFIX = "]}".getBytes(StandardCharsets.US_ASCII);
    private static final int WRAPPER_BYTES = PREFIX.length + SUFFIX.length;
    private static final Pattern ULID = Pattern.compile("[0-7][0-9A-HJKMNP-TV-Z]{25}");

    private final CustomerIOHttp http;
    private final boolean event;
    private final int batchSize;
    private final JsonSerializationSchema serializer;
    private final Optional<RowErrorCollector> outcomes;
    private final List<byte[]> entries = new ArrayList<>();
    private final List<SeaTunnelRow> rows = new ArrayList<>();
    private final Object lock = new Object();
    private int bytes = WRAPPER_BYTES;
    private boolean failed;
    private volatile boolean closed;

    CustomerIOWriter(
            CustomerIOTransport transport,
            boolean event,
            int batchSize,
            SeaTunnelRowType schema,
            Context context) {
        this.http = new CustomerIOHttp(transport);
        this.event = event;
        this.batchSize = batchSize;
        this.serializer = new JsonSerializationSchema(schema);
        this.outcomes = context.getRowErrorCollector();
        if (outcomes.isPresent()) {
            context.enableDeferredTerminalWriteOutcomes();
        }
        context.registerFlushAction(() -> flushNow(RowErrorPhase.FLUSH, null));
    }

    /**
     * Validates and serializes the new row before it can cause an existing batch to be sent.
     *
     * <p>Checking the incoming row first leaves the pending batch unchanged when that row is
     * invalid.
     */
    @Override
    public void write(SeaTunnelRow row) throws IOException {
        synchronized (lock) {
            active();
            byte[] item = entry(row);
            if (bytes + item.length + (entries.isEmpty() ? 0 : 1) >= BATCH_BYTES) {
                flush(RowErrorPhase.WRITE, null);
            }
            bytes += item.length + (entries.isEmpty() ? 0 : 1);
            entries.add(item);
            if (outcomes.isPresent()) {
                // The engine correlates deferred outcomes by the original row identity.
                rows.add(row);
            }
            if (entries.size() == batchSize) {
                flush(RowErrorPhase.WRITE, null);
            }
        }
    }

    private byte[] entry(SeaTunnelRow row) throws IOException {
        if (row.getRowKind() != RowKind.INSERT
                && (event || row.getRowKind() != RowKind.UPDATE_AFTER)) {
            throw CustomerIOJson.failure("row kind is unsupported for this Track API operation");
        }
        ObjectNode attributes;
        try {
            // The serializer reuses its tree. Shallow-copy the fields needed for this request.
            JsonNode source = serializer.convert(row);
            attributes = CustomerIOJson.object();
            source.fields()
                    .forEachRemaining(field -> attributes.set(field.getKey(), field.getValue()));
        } catch (RuntimeException ignored) {
            throw CustomerIOJson.failure("could not convert the input row to JSON");
        }
        String email = requiredText(attributes.remove("person_email"), "person_email", 254);
        ObjectNode item =
                CustomerIOJson.object()
                        .put("type", "person")
                        .put("action", event ? "event" : "identify");
        item.putObject("identifiers").put("email", email);
        if (event) {
            item.put("name", requiredText(attributes.remove("event_name"), "event_name", 100));
            JsonNode id = attributes.remove("event_id");
            if (id != null && !id.isNull()) {
                if (!id.isTextual() || !ULID.matcher(id.textValue()).matches()) {
                    throw CustomerIOJson.failure("event_id must be an uppercase ULID");
                }
                item.set("id", id);
            }
            JsonNode time = attributes.remove("timestamp");
            if (time != null && !time.isNull()) {
                item.put("timestamp", CustomerIOJson.timestamp(time));
            }
        }
        item.set("attributes", attributes);
        return CustomerIOJson.sinkEntity(item, ENTITY_BYTES);
    }

    private static String requiredText(JsonNode value, String key, int maxBytes)
            throws IOException {
        if (value == null
                || !value.isTextual()
                || value.textValue().isBlank()
                || !value.textValue().strip().equals(value.textValue())
                || value.textValue().chars().anyMatch(Character::isISOControl)
                || value.textValue().length() > maxBytes
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value.textValue())
                || value.textValue().getBytes(StandardCharsets.UTF_8).length > maxBytes) {
            throw CustomerIOJson.failure(key + " must be a nonempty string within its UTF-8 limit");
        }
        return value.textValue();
    }

    private void active() throws IOException {
        if (closed || failed) {
            throw CustomerIOJson.failure("Track writer is closed or a previous batch failed");
        }
    }

    private void flushNow(RowErrorPhase phase, Long id) throws IOException {
        synchronized (lock) {
            active();
            flush(phase, id);
        }
    }

    /**
     * Sends a detached batch once. No follow-up flush can replay an ambiguous or rejected batch.
     */
    private void flush(RowErrorPhase phase, Long id) throws IOException {
        if (entries.isEmpty()) {
            return;
        }
        ByteArrayOutputStream payload = new ByteArrayOutputStream(bytes);
        payload.writeBytes(PREFIX);
        for (int index = 0; index < entries.size(); index++) {
            if (index > 0) {
                payload.write(',');
            }
            payload.writeBytes(entries.get(index));
        }
        payload.writeBytes(SUFFIX);
        try {
            Reply reply = http.write(payload.toByteArray());
            BitSet rejected = rejectionIndexes(reply, entries.size());
            if (!rejected.isEmpty() && !outcomes.isPresent()) {
                throw CustomerIOJson.failure(
                        "Track returned HTTP 207; "
                                + rejected.cardinality()
                                + " rows rejected and the remaining rows already accepted");
            }
            if (outcomes.isPresent()) {
                report(outcomes.get(), phase, id, rejected);
            }
        } catch (IOException error) {
            failed = true;
            throw new IOException("Customer.io Track batch failed: " + error.getMessage());
        } finally {
            clear();
        }
    }

    /**
     * Validates every zero-based HTTP 207 index before reporting any outcome. Multiple errors for
     * the same entry count as one rejection.
     */
    private static BitSet rejectionIndexes(Reply reply, int count) throws IOException {
        BitSet rejected = new BitSet(count);
        if (reply.status == 200) {
            return rejected;
        }
        if (reply.status != 207) {
            throw CustomerIOJson.failure(
                    reply.status == 0
                            ? "HTTPS response unavailable; batch outcome is unknown"
                            : "unexpected HTTP " + reply.status + "; batch will not be retried");
        }
        JsonNode errors = CustomerIOJson.parse(reply.body).path("errors");
        if (!errors.isArray() || errors.isEmpty() || errors.size() > count * 32) {
            throw CustomerIOJson.failure(
                    "invalid Track HTTP 207 response; batch outcome is unknown");
        }
        for (JsonNode error : errors) {
            JsonNode index = error.path("batch_index");
            if (!index.isIntegralNumber()
                    || !index.canConvertToInt()
                    || index.intValue() < 0
                    || index.intValue() >= count) {
                throw CustomerIOJson.failure(
                        "invalid Track batch rejection index; batch outcome is unknown");
            }
            rejected.set(index.intValue());
        }
        return rejected;
    }

    /**
     * Reports deferred outcomes against the original row objects in request order so the engine can
     * match each result to its input even when two rows have identical values.
     */
    private void report(RowErrorCollector collector, RowErrorPhase phase, Long id, BitSet rejected)
            throws IOException {
        try {
            for (int index = 0; index < rows.size(); index++) {
                SeaTunnelRow row = rows.get(index);
                if (rejected.get(index)) {
                    collector.collect(
                            new RowErrorEvent(
                                    phase,
                                    id,
                                    row,
                                    CustomerIOJson.failure(
                                            "Track rejected the row at batch index " + index)));
                } else {
                    collector.collectWriteSuccess(row);
                }
            }
        } catch (Exception ignored) {
            throw CustomerIOJson.failure("could not report Track batch row outcomes");
        }
    }

    private void clear() {
        entries.clear();
        rows.clear();
        bytes = WRAPPER_BYTES;
    }

    /**
     * Flushes the final buffer before an engine checkpoint or end-of-input commit.
     *
     * <p>The provider acknowledgement is received before the engine captures the writer state.
     */
    @Override
    public Optional<Void> prepareCommit() throws IOException {
        return prepare(null);
    }

    @Override
    public Optional<Void> prepareCommit(long checkpointId) throws IOException {
        return prepare(checkpointId);
    }

    private Optional<Void> prepare(Long id) throws IOException {
        flushNow(RowErrorPhase.PREPARE_COMMIT, id);
        return Optional.empty();
    }

    /**
     * There is no remote transaction to abort. Discard the unsent batch on recovery.
     *
     * <p>This operation must leave the writer unable to resend an accepted batch.
     */
    @Override
    public void abortPrepare() {
        synchronized (lock) {
            failed = true;
            clear();
        }
    }

    /**
     * Closes outstanding work without sending records during cancellation or failure cleanup.
     *
     * <p>The socket is closed before acquiring the buffer lock so cancellation can unblock a
     * request in progress.
     */
    @Override
    public void close() {
        closed = true;
        http.close();
        synchronized (lock) {
            clear();
        }
    }
}
