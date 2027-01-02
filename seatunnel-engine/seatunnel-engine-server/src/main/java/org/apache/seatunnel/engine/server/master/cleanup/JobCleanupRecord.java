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

package org.apache.seatunnel.engine.server.master.cleanup;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Terminal job state owned by one initialization. Keep the deployment values alongside the ordinary
 * state keys because locations alone cannot identify a deployment after a restore.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class JobCleanupRecord implements IdentifiedDataSerializable {

    private static final int EXECUTION_IDS = -2;

    private long ownerInitializationTimestamp;
    private JobStatus finalStatus;
    private Set<Object> stateKeys = new LinkedHashSet<>();
    private Set<Object> timestampKeys = new LinkedHashSet<>();
    private long createTimeMillis;

    /**
     * Values to compare before deleting deployment keys. A delayed cleanup can outlive the
     * allocation at the same task group location, including after a master switch.
     */
    private final Map<String, Long> executionIds = new LinkedHashMap<>();

    @Override
    public int getFactoryId() {
        return ResourceDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ResourceDataSerializerHook.JOB_CLEANUP_RECORD_TYPE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(ownerInitializationTimestamp);
        out.writeString(finalStatus == null ? null : finalStatus.name());
        // Preserve the legacy field order when no deployments were recorded. The state key count
        // could only be non-negative or -1, leaving -2 available for an execution snapshot.
        if (!executionIds.isEmpty()) {
            out.writeInt(EXECUTION_IDS);
            out.writeInt(executionIds.size());
            for (Map.Entry<String, Long> entry : executionIds.entrySet()) {
                out.writeString(entry.getKey());
                out.writeLong(entry.getValue());
            }
        }
        writeSet(out, stateKeys);
        writeSet(out, timestampKeys);
        out.writeLong(createTimeMillis);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        ownerInitializationTimestamp = in.readLong();
        String statusName = in.readString();
        finalStatus = statusName == null ? null : JobStatus.valueOf(statusName);
        executionIds.clear();
        int stateKeyCount = in.readInt();
        if (stateKeyCount == EXECUTION_IDS) {
            int count = in.readInt();
            if (count <= 0) {
                throw new IOException("Invalid execution ID count " + count);
            }
            for (int i = 0; i < count; i++) {
                executionIds.put(in.readString(), in.readLong());
            }
            stateKeyCount = in.readInt();
        }
        stateKeys = readSet(in, stateKeyCount);
        timestampKeys = readSet(in, in.readInt());
        createTimeMillis = in.readLong();
    }

    private void writeSet(ObjectDataOutput out, Set<Object> values) throws IOException {
        if (values == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(values.size());
        for (Object value : values) {
            out.writeObject(value);
        }
    }

    private Set<Object> readSet(ObjectDataInput in, int size) throws IOException {
        if (size < 0) {
            return null;
        }
        Set<Object> values = new LinkedHashSet<>(size);
        for (int i = 0; i < size; i++) {
            values.add(in.readObject());
        }
        return values;
    }
}
