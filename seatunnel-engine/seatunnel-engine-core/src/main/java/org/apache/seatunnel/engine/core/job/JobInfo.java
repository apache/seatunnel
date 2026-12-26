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
import lombok.Data;

import java.io.IOException;

@Data
public class JobInfo implements IdentifiedDataSerializable {
    private Long initializationTimestamp;

    private com.hazelcast.internal.serialization.Data jobImmutableInformation;

    /**
     * Unique execution-run identifier isolating concurrent or sequential runs sharing the same
     * jobId (for example savepoint recovery or re-submission).
     */
    private String jobRunId;

    /** A factory-only flag so legacy type 4 consumes exactly its original byte layout. */
    private transient boolean readRunId;

    public JobInfo() {}

    /** Creates the reader for the new, run-scoped wire format. */
    public JobInfo(boolean readRunId) {
        this.readRunId = readRunId;
    }

    /** Creates job metadata with a persisted run identifier. */
    public JobInfo(
            Long initializationTimestamp,
            com.hazelcast.internal.serialization.Data jobImmutableInformation,
            String jobRunId) {
        this.initializationTimestamp = initializationTimestamp;
        this.jobImmutableInformation = jobImmutableInformation;
        this.jobRunId = jobRunId;
    }

    /**
     * Creates a job info record without an explicit run identifier.
     *
     * @param initializationTimestamp job initialization timestamp in milliseconds
     * @param jobImmutableInformation serialized immutable job metadata
     */
    public JobInfo(
            Long initializationTimestamp,
            com.hazelcast.internal.serialization.Data jobImmutableInformation) {
        this(initializationTimestamp, jobImmutableInformation, null);
    }

    @Override
    public int getFactoryId() {
        return JobDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return jobRunId == null
                ? JobDataSerializerHook.JOB_INFO
                : JobDataSerializerHook.RUN_SCOPED_JOB_INFO;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(initializationTimestamp);
        IOUtil.writeData(out, jobImmutableInformation);
        if (jobRunId != null) {
            out.writeString(jobRunId);
        }
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        initializationTimestamp = in.readLong();
        jobImmutableInformation = IOUtil.readData(in);
        jobRunId = readRunId ? in.readString() : null;
    }
}
