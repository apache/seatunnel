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

package org.apache.seatunnel.engine.e2e.partialack;

import org.apache.seatunnel.api.serialization.Serializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

/**
 * Java-serialization based {@link Serializer} for {@link PartialAckWriterState}.
 *
 * <p>The sink publishes this serializer through {@code getWriterStateSerializer()}, so the engine
 * serializes every writer state with exactly this codec; the checkpoint storage probe uses the same
 * codec to decode what the coordinator actually persisted.
 */
public class PartialAckWriterStateSerializer implements Serializer<PartialAckWriterState> {

    private static final long serialVersionUID = 1L;

    @Override
    public byte[] serialize(PartialAckWriterState obj) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeInt(obj.getSubtaskIndex());
            out.writeLong(obj.getRows());
            out.writeLong(obj.getCheckpointId());
        }
        return bytes.toByteArray();
    }

    @Override
    public PartialAckWriterState deserialize(byte[] serialized) throws IOException {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(serialized))) {
            return new PartialAckWriterState(in.readInt(), in.readLong(), in.readLong());
        } catch (Exception e) {
            throw new IOException("Not a PartialAckWriterState payload", e);
        }
    }
}
