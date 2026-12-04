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

package org.apache.seatunnel.engine.server.serializable;

import org.apache.seatunnel.api.signal.FlushSignal;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.trace.StainTraceConstants;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.EOFException;
import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.util.HashMap;
import java.util.Map;

/**
 * Engine record layout used for rows and control signals at a serialized record boundary.
 *
 * <p>The transport supplies its primitive stream and encodings for nullable strings and arbitrary
 * row fields. Implementations reading the 3.1 layout must use the same primitive byte order, string
 * encoding and field serializers as the writer. Local queues continue to exchange Record directly.
 */
public abstract class RecordPayloadCodec<I extends DataInput, O extends DataOutput> {
    protected abstract void writeString(O out, String value) throws IOException;

    protected abstract String readString(I in) throws IOException;

    protected abstract void writeField(O out, Object value) throws IOException;

    protected abstract <T> T readField(I in) throws IOException;

    private static final byte TYPE_CHECKPOINT_BARRIER = 0;
    /**
     * Legacy SeaTunnelRow record type.
     *
     * <p>Keep this value for backward compatibility because new members must still be able to read
     * payloads produced by old serializers.
     */
    private static final byte TYPE_SEATUNNEL_ROW_V1 = 1;

    // Kept only for reading data written by old serializer implementations.
    private static final byte TYPE_SEATUNNEL_ROW_V3 = 3;

    private static final byte EXTENDED_ROW_ARITY_MARKER = -1;
    private static final int EXTENDED_ROW_ARITY_MAGIC = 0x524F5741;
    private static final int MAX_TRACE_PAYLOAD_LENGTH = 8 * 1024;

    private static final byte TYPE_SEATUNNEL_FLUSH_SIGNAL_V1 = 4;

    /**
     * Writes checkpoints or rows while filtering oversized stain trace payloads from row options.
     */
    protected final void writeRecord(O out, Record record) throws IOException {
        Object data = record.getData();
        if (data instanceof CheckpointBarrier) {
            CheckpointBarrier checkpointBarrier = (CheckpointBarrier) data;
            out.writeByte(TYPE_CHECKPOINT_BARRIER);
            out.writeLong(checkpointBarrier.getId());
            out.writeLong(checkpointBarrier.getTimestamp());
            writeString(out, checkpointBarrier.getCheckpointType().getName());
            writeField(out, checkpointBarrier.getPrepareCloseTasks());
            writeField(out, checkpointBarrier.getClosedTasks());
        } else if (data instanceof SeaTunnelRow) {
            SeaTunnelRow row = (SeaTunnelRow) data;
            Map<String, Object> opts = buildSerializableOptions(row);
            out.writeByte(TYPE_SEATUNNEL_ROW_V1);
            writeString(out, row.getTableId());
            out.writeByte(row.getRowKind().toByteValue());
            writeRowArity(out, row.getArity());
            for (Object field : row.getFields()) {
                writeField(out, field);
            }
            out.writeBoolean(opts != null);
            if (opts != null) {
                writeField(out, opts);
            }
        } else if (data instanceof FlushSignal) {
            FlushSignal flushSignal = (FlushSignal) data;
            out.writeByte(TYPE_SEATUNNEL_FLUSH_SIGNAL_V1);
            out.writeLong(flushSignal.getJobId());
            out.writeLong(flushSignal.getTaskId());
            out.writeLong(flushSignal.getCreatedTime());
        } else {
            throw new UnsupportedEncodingException(
                    "Unsupported serialize class: " + data.getClass());
        }
    }

    /**
     * Reads both legacy and current row encodings so upgraded clusters can still deserialize data.
     */
    protected final Record readRecord(I in) throws IOException {
        Object data;
        byte dataType = in.readByte();
        if (dataType == TYPE_CHECKPOINT_BARRIER) {
            data =
                    new CheckpointBarrier(
                            in.readLong(),
                            in.readLong(),
                            CheckpointType.fromName(readString(in)),
                            readField(in),
                            readField(in));
        } else if (dataType == TYPE_SEATUNNEL_ROW_V1 || dataType == TYPE_SEATUNNEL_ROW_V3) {
            String tableId = readString(in);
            byte rowKind = in.readByte();
            int arity = readRowArity(in);
            SeaTunnelRow row = new SeaTunnelRow(arity);
            row.setTableId(tableId);
            row.setRowKind(RowKind.fromByteValue(rowKind));
            for (int i = 0; i < arity; i++) {
                row.setField(i, readField(in));
            }
            Map<String, Object> opts = null;
            if (dataType == TYPE_SEATUNNEL_ROW_V3) {
                opts = readField(in);
            } else {
                // Legacy V1 payload may not contain the options marker and map tail.
                try {
                    if (in.readBoolean()) {
                        opts = readField(in);
                    }
                } catch (EOFException ignore) {
                    // Ignore; this is legacy V1 bytes without the marker.
                }
            }
            if (opts != null && !opts.isEmpty()) {
                row.setOptions(opts);
            }
            data = row;
        } else if (dataType == TYPE_SEATUNNEL_FLUSH_SIGNAL_V1) {
            data = new FlushSignal(in.readLong(), in.readLong(), in.readLong());
        } else {
            throw new UnsupportedEncodingException(
                    "Unsupported deserialize data type: " + dataType);
        }
        return new Record(data);
    }

    /**
     * Builds the options map to be serialized with a row.
     *
     * <p>Returns {@code null} when the row has no options worth transmitting. Otherwise returns a
     * shallow copy of the row's options map with any invalid StainTrace payload removed.
     */
    private Map<String, Object> buildSerializableOptions(SeaTunnelRow row) {
        Map<String, Object> source = row.getOptionsOrNull();
        if (source == null || source.isEmpty()) {
            return null;
        }
        Map<String, Object> opts = new HashMap<>(source);
        Object payloadObj = opts.get(StainTraceConstants.TRACE_PAYLOAD_OPTION_KEY);
        if (payloadObj instanceof byte[]) {
            byte[] payload = (byte[]) payloadObj;
            if (payload.length <= 0 || payload.length > MAX_TRACE_PAYLOAD_LENGTH) {
                opts.remove(StainTraceConstants.TRACE_PAYLOAD_OPTION_KEY);
            }
        }
        return opts.isEmpty() ? null : opts;
    }

    /**
     * Keep the legacy single-byte arity encoding for rows up to {@link Byte#MAX_VALUE} so mixed
     * old/new clusters can continue to deserialize valid legacy records during rolling upgrades.
     */
    private void writeRowArity(O out, int arity) throws IOException {
        if (arity <= Byte.MAX_VALUE) {
            out.writeByte(arity);
            return;
        }
        out.writeByte(EXTENDED_ROW_ARITY_MARKER);
        out.writeInt(EXTENDED_ROW_ARITY_MAGIC);
        out.writeInt(arity);
    }

    private int readRowArity(I in) throws IOException {
        byte encodedArity = in.readByte();
        if (encodedArity >= 0) {
            return encodedArity;
        }
        in.readInt();
        return in.readInt();
    }
}
