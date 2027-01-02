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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.api.source.MetricAccuracy;
import org.apache.seatunnel.api.source.MetricValue;
import org.apache.seatunnel.api.source.SourceEnumeratorMetrics;
import org.apache.seatunnel.api.source.SourcePosition;
import org.apache.seatunnel.api.source.SourceReaderMetrics;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressEnvelope;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressOwner;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

/** Bounded codec for source metrics and their task identities. */
final class CdcProgressReportSerializer {

    // Transport bounds apply to optional diagnostics, not to source/checkpoint state.
    static final int MAX_BATCH_ENTRIES = 100_000;
    private static final int MAX_FIELDS = 32;
    private static final int MAX_COORDINATE_LENGTH = 65536;

    private CdcProgressReportSerializer() {}

    static void writeGroup(ObjectDataOutput out, TaskGroupLocation group) throws IOException {
        out.writeLong(group.getJobId());
        out.writeInt(group.getPipelineId());
        out.writeLong(group.getTaskGroupId());
    }

    static TaskGroupLocation readGroup(ObjectDataInput in) throws IOException {
        return new TaskGroupLocation(in.readLong(), in.readInt(), in.readLong());
    }

    static void writeEnvelope(ObjectDataOutput out, CdcProgressEnvelope<?> envelope)
            throws IOException {
        writeText(out, envelope.getOwner().name(), 32);
        TaskLocation task = envelope.getTaskLocation();
        writeGroup(out, task.getTaskGroupLocation());
        out.writeLong(task.getTaskID());
        out.writeInt(task.getTaskIndex());
        out.writeLong(envelope.getSourceVertexId());
        out.writeLong(envelope.getExecutionAttemptId());
        out.writeLong(envelope.getReportSequence());
        out.writeLong(envelope.getObservedAt());
        if (envelope.getOwner() == CdcProgressOwner.READER) {
            SourceReaderMetrics reader = (SourceReaderMetrics) envelope.getReport();
            writeText(out, reader.getPhase(), 64);
            out.writeBoolean(reader.getActiveSplitId() != null);
            if (reader.getActiveSplitId() != null) {
                writeText(out, reader.getActiveSplitId(), 1024);
            }
            MetricValue<SourcePosition> position = reader.getPosition();
            // Keep other reports and the reader phase when a native position exceeds the wire
            // limit.
            if (position.isPresent()
                    && position.getValue().getCoordinates().values().stream()
                            .anyMatch(value -> value.length() > MAX_COORDINATE_LENGTH)) {
                position = MetricValue.unavailable();
            }
            writeText(out, position.getAccuracy().name(), 32);
            if (position.isPresent()) {
                SourcePosition value = position.getValue();
                writeText(out, value.getFamily(), 256);
                out.writeInt(value.getSchemaVersion());
                writeMap(out, value.getCoordinates(), MAX_COORDINATE_LENGTH);
            }
            out.writeLong(reader.getLastPositionChangeAt());
            out.writeBoolean(reader.getLastSourceEventAt() != null);
            if (reader.getLastSourceEventAt() != null) {
                out.writeLong(reader.getLastSourceEventAt());
            }
            writeMap(out, reader.getDetails(), 256);
        } else {
            SourceEnumeratorMetrics enumerator = (SourceEnumeratorMetrics) envelope.getReport();
            writeText(out, enumerator.getPhase(), 64);
            writeCount(out, enumerator.getPendingSplitCount());
            writeCount(out, enumerator.getAssignedSplitCount());
            writeCount(out, enumerator.getInFlightSplitCount());
            writeCount(out, enumerator.getCompletedSplitCount());
            writeCount(out, enumerator.getUnsplitUnitCount());
            writeMap(out, enumerator.getDetails(), 256);
        }
    }

    static CdcProgressEnvelope<?> readEnvelope(ObjectDataInput in) throws IOException {
        CdcProgressOwner owner = readEnum(in, CdcProgressOwner.class);
        TaskGroupLocation group = readGroup(in);
        long taskId = in.readLong();
        TaskLocation task = new TaskLocation(group, 0, in.readInt());
        task.setTaskID(taskId);
        long vertex = in.readLong();
        long attempt = in.readLong();
        long sequence = in.readLong();
        long observedAt = in.readLong();
        try {
            Object report = owner == CdcProgressOwner.READER ? readReader(in) : readEnumerator(in);
            return new CdcProgressEnvelope<>(
                    owner, task, vertex, attempt, sequence, observedAt, report);
        } catch (IllegalArgumentException invalid) {
            throw new IOException("Invalid source progress report", invalid);
        }
    }

    private static SourceReaderMetrics readReader(ObjectDataInput in) throws IOException {
        String phase = readText(in, 64);
        String split = in.readBoolean() ? readText(in, 1024) : null;
        MetricAccuracy accuracy = readEnum(in, MetricAccuracy.class);
        SourcePosition position =
                present(accuracy)
                        ? new SourcePosition(
                                readText(in, 256), in.readInt(), readMap(in, MAX_COORDINATE_LENGTH))
                        : null;
        return new SourceReaderMetrics(
                phase,
                split,
                value(accuracy, position),
                in.readLong(),
                in.readBoolean() ? in.readLong() : null,
                readMap(in, 256));
    }

    private static SourceEnumeratorMetrics readEnumerator(ObjectDataInput in) throws IOException {
        return new SourceEnumeratorMetrics(
                readText(in, 64),
                readCount(in),
                readCount(in),
                readCount(in),
                readCount(in),
                readCount(in),
                readMap(in, 256));
    }

    private static void writeCount(ObjectDataOutput out, MetricValue<Integer> count)
            throws IOException {
        writeText(out, count.getAccuracy().name(), 32);
        if (count.isPresent()) {
            out.writeInt(count.getValue());
        }
    }

    private static MetricValue<Integer> readCount(ObjectDataInput in) throws IOException {
        MetricAccuracy accuracy = readEnum(in, MetricAccuracy.class);
        return value(accuracy, present(accuracy) ? in.readInt() : null);
    }

    private static boolean present(MetricAccuracy accuracy) {
        return accuracy == MetricAccuracy.EXACT || accuracy == MetricAccuracy.BEST_EFFORT;
    }

    private static <T> MetricValue<T> value(MetricAccuracy accuracy, T value) throws IOException {
        switch (accuracy) {
            case EXACT:
                return MetricValue.exact(value);
            case BEST_EFFORT:
                return MetricValue.bestEffort(value);
            case UNAVAILABLE:
                return MetricValue.unavailable();
            case UNSUPPORTED:
                return MetricValue.unsupported();
            default:
                throw new IOException("Invalid metric accuracy");
        }
    }

    private static void writeMap(ObjectDataOutput out, Map<String, String> values, int limit)
            throws IOException {
        validateSize(values.size(), "field", MAX_FIELDS);
        out.writeInt(values.size());
        for (Map.Entry<String, String> entry : values.entrySet()) {
            writeText(out, entry.getKey(), 256);
            writeText(out, entry.getValue(), limit);
        }
    }

    private static Map<String, String> readMap(ObjectDataInput in, int limit) throws IOException {
        int size = readSize(in, "field", MAX_FIELDS);
        Map<String, String> values = new LinkedHashMap<>();
        for (int i = 0; i < size; i++) {
            if (values.put(readText(in, 256), readText(in, limit)) != null) {
                throw new IOException("Duplicate source progress field");
            }
        }
        return values;
    }

    // Lengths use the same UTF-16 units as the source contract. Validate before allocating.
    private static void writeText(ObjectDataOutput out, String text, int maximum)
            throws IOException {
        validateSize(text.length(), "character", maximum);
        out.writeInt(text.length());
        out.writeChars(text);
    }

    private static String readText(ObjectDataInput in, int maximum) throws IOException {
        int size = readSize(in, "character", maximum);
        char[] text = new char[size];
        for (int i = 0; i < size; i++) {
            text[i] = in.readChar();
        }
        return new String(text);
    }

    private static <E extends Enum<E>> E readEnum(ObjectDataInput in, Class<E> type)
            throws IOException {
        String name = readText(in, 32);
        try {
            return Enum.valueOf(type, name);
        } catch (IllegalArgumentException invalid) {
            throw new IOException("Invalid CDC progress " + type.getSimpleName());
        }
    }

    static int readSize(ObjectDataInput in, String valueName) throws IOException {
        return readSize(in, valueName, MAX_BATCH_ENTRIES);
    }

    static int readSize(ObjectDataInput in, String valueName, int maximum) throws IOException {
        int size = in.readInt();
        validateSize(size, valueName, maximum);
        return size;
    }

    static void validateSize(int size, String valueName, int maximum) throws IOException {
        if (size < 0 || size > maximum) {
            throw new IOException("Invalid CDC progress " + valueName + " count: " + size);
        }
    }
}
