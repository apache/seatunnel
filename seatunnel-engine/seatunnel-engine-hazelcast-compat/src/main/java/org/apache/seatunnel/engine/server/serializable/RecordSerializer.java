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

import org.apache.seatunnel.api.table.type.Record;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.StreamSerializer;

import java.io.IOException;

/** Hazelcast serializer registration for the SeaTunnel 3.1 record layout. */
public class RecordSerializer extends RecordPayloadCodec<ObjectDataInput, ObjectDataOutput>
        implements StreamSerializer<Record> {

    @Override
    public void write(ObjectDataOutput out, Record record) throws IOException {
        writeRecord(out, record);
    }

    @Override
    public Record read(ObjectDataInput in) throws IOException {
        return readRecord(in);
    }

    @Override
    protected void writeString(ObjectDataOutput out, String value) throws IOException {
        out.writeString(value);
    }

    @Override
    protected String readString(ObjectDataInput in) throws IOException {
        return in.readString();
    }

    @Override
    protected void writeField(ObjectDataOutput out, Object value) throws IOException {
        out.writeObject(value);
    }

    @Override
    protected <T> T readField(ObjectDataInput in) throws IOException {
        return in.readObject();
    }

    @Override
    public int getTypeId() {
        return TypeId.RECORD;
    }
}
