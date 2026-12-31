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

package org.apache.seatunnel.engine.core.job;

import org.apache.seatunnel.engine.core.serializable.JobDataSerializerHook;

import com.hazelcast.internal.nio.IOUtil;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.AllArgsConstructor;
import lombok.Data;

import java.io.IOException;

@AllArgsConstructor
@Data
public class JobInfo implements IdentifiedDataSerializable {
    private static final long WITH_REGISTRATION_ID = -1L;

    private Long initializationTimestamp;

    private com.hazelcast.internal.serialization.Data jobImmutableInformation;

    // Restoring a master reuses the registration. A new submission can have the same wall time.
    private long registrationId;

    public JobInfo() {}

    public JobInfo(Long initializationTimestamp, com.hazelcast.internal.serialization.Data data) {
        this(initializationTimestamp, data, initializationTimestamp);
    }

    @Override
    public int getFactoryId() {
        return JobDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return JobDataSerializerHook.JOB_INFO;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        // Conditional removal compares binary values. Re-encode a restored legacy entry exactly.
        if (registrationId != initializationTimestamp) {
            out.writeLong(WITH_REGISTRATION_ID);
            out.writeLong(registrationId);
        }
        out.writeLong(initializationTimestamp);
        IOUtil.writeData(out, jobImmutableInformation);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        long first = in.readLong();
        registrationId = first == WITH_REGISTRATION_ID ? in.readLong() : first;
        initializationTimestamp = first == WITH_REGISTRATION_ID ? in.readLong() : first;
        jobImmutableInformation = IOUtil.readData(in);
    }
}
