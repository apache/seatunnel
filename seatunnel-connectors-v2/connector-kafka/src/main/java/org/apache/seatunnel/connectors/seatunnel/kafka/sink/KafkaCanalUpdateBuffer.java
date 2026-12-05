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

package org.apache.seatunnel.connectors.seatunnel.kafka.sink;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonToken;

import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.common.utils.SerializationUtils;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.Consumer;

/** Owns at most one immutable before-image, including its routing, between writes/checkpoints. */
final class KafkaCanalUpdateBuffer {
    private final JsonFactory jsonFactory = new JsonFactory();
    private final int subtask;
    private final int parallelism;
    private PendingRecord pending;

    KafkaCanalUpdateBuffer(int subtask, int parallelism) {
        this.subtask = subtask;
        this.parallelism = parallelism;
    }

    /**
     * Merges adjacent updates of the same table/key/route. Other changelog events retain their
     * DELETE/INSERT representation, so interleaving or changed routing never loses an old key. The
     * caller must preserve before/after order for each key on one writer.
     */
    void write(
            RowKind kind,
            String tableId,
            ProducerRecord<byte[], byte[]> record,
            Consumer<ProducerRecord<byte[], byte[]>> send) {
        try {
            if (pending != null) {
                ProducerRecord<byte[], byte[]> before = pending.record();
                if (kind == RowKind.UPDATE_AFTER
                        && Objects.equals(pending.tableId, tableId)
                        && sameRouteAndKey(before, record)) {
                    send.accept(
                            new ProducerRecord<>(
                                    record.topic(),
                                    record.partition(),
                                    record.timestamp(),
                                    record.key(),
                                    merge(before.value(), record.value()),
                                    record.headers()));
                    pending = null;
                    return;
                }
                send.accept(before);
                pending = null;
            }
            if (kind == RowKind.UPDATE_BEFORE) {
                pending = new PendingRecord(record, tableId, subtask, parallelism);
            } else {
                // An unmatched UPDATE_AFTER is already serialized as INSERT by Canal.
                send.accept(record);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot combine Kafka Canal update records", e);
        }
    }

    /**
     * Replaces only the Canal envelope fields. Copy numeric tokens as text so DECIMAL scale,
     * floating-point exponent notation and large integer digits match the original serializer.
     */
    private byte[] merge(byte[] before, byte[] after) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (JsonParser parser = jsonFactory.createParser(after);
                JsonGenerator generator = jsonFactory.createGenerator(bytes)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new IOException("Expected a Canal object");
            }
            generator.writeStartObject();
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String name = parser.currentName();
                parser.nextToken();
                generator.writeFieldName(name);
                if ("old".equals(name)) {
                    parser.skipChildren();
                    copyBeforeData(before, generator);
                } else if ("type".equals(name)) {
                    parser.skipChildren();
                    generator.writeString("UPDATE");
                } else {
                    copyValue(parser, generator);
                }
            }
            generator.writeEndObject();
        }
        return bytes.toByteArray();
    }

    private void copyBeforeData(byte[] before, JsonGenerator generator) throws IOException {
        try (JsonParser parser = jsonFactory.createParser(before)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new IOException("Expected a Canal before-image object");
            }
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String name = parser.currentName();
                parser.nextToken();
                if ("data".equals(name)) {
                    copyValue(parser, generator);
                    return;
                }
                parser.skipChildren();
            }
            throw new IOException("Missing Canal before-image data");
        }
    }

    private void copyValue(JsonParser parser, JsonGenerator generator) throws IOException {
        int depth = 0;
        do {
            JsonToken token = parser.currentToken();
            if (token == null) {
                throw new IOException("Incomplete Canal value");
            }
            if (token.isNumeric()) {
                generator.writeNumber(parser.getText());
            } else {
                generator.copyCurrentEvent(parser);
            }
            if (token.isStructStart()) {
                depth++;
            } else if (token.isStructEnd()) {
                depth--;
            }
            if (depth == 0) {
                return;
            }
        } while (parser.nextToken() != null);
        throw new IOException("Incomplete Canal value");
    }

    private boolean sameRouteAndKey(
            ProducerRecord<byte[], byte[]> before, ProducerRecord<byte[], byte[]> after) {
        return Objects.equals(before.topic(), after.topic())
                && Objects.equals(before.partition(), after.partition())
                && Arrays.equals(before.key(), after.key());
    }

    /** The byte snapshot is detached from the writer and from mutable upstream rows. */
    byte[] snapshot() {
        return pending == null ? null : SerializationUtils.serialize(pending);
    }

    /**
     * Restores an old image only to the same writer assignment; rescaling cannot preserve pairs.
     */
    void restore(byte[] state) {
        if (state == null) {
            return;
        }
        if (pending != null) {
            throw new IllegalArgumentException(
                    "Cannot restore multiple pending Kafka Canal updates");
        }
        PendingRecord restored =
                SerializationUtils.deserialize(
                        state, KafkaCanalUpdateBuffer.class.getClassLoader());
        if (restored.subtask != subtask || restored.parallelism != parallelism) {
            throw new IllegalArgumentException("Cannot rescale a pending Kafka Canal update");
        }
        pending = restored;
    }

    /** Closing cannot safely send after the last transaction has already been prepared. */
    void checkComplete() {
        if (pending != null) {
            throw new IllegalStateException(
                    "Kafka Canal input ended with an unmatched UPDATE_BEFORE");
        }
    }

    /** Versioned Java state stores serialized payloads, never references to reusable rows. */
    private static final class PendingRecord implements Serializable {
        private static final long serialVersionUID = 1L;
        private final String tableId;
        private final String topic;
        private final Integer partition;
        private final Long timestamp;
        private final byte[] key;
        private final byte[] value;
        private final String[] headerNames;
        private final byte[][] headerValues;
        private final int subtask;
        private final int parallelism;

        private PendingRecord(
                ProducerRecord<byte[], byte[]> record,
                String tableId,
                int subtask,
                int parallelism) {
            this.tableId = tableId;
            this.topic = record.topic();
            this.partition = record.partition();
            this.timestamp = record.timestamp();
            this.key = record.key().clone();
            this.value = record.value().clone();
            this.subtask = subtask;
            this.parallelism = parallelism;
            Header[] headers = record.headers().toArray();
            this.headerNames = new String[headers.length];
            this.headerValues = new byte[headers.length][];
            for (int i = 0; i < headers.length; i++) {
                headerNames[i] = headers[i].key();
                headerValues[i] = headers[i].value() == null ? null : headers[i].value().clone();
            }
        }

        private ProducerRecord<byte[], byte[]> record() {
            RecordHeaders headers = new RecordHeaders();
            for (int i = 0; i < headerNames.length; i++) {
                headers.add(
                        headerNames[i], headerValues[i] == null ? null : headerValues[i].clone());
            }
            return new ProducerRecord<>(
                    topic, partition, timestamp, key.clone(), value.clone(), headers);
        }
    }
}
