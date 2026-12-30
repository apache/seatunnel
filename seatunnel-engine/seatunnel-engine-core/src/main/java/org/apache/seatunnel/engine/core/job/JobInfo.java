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
import java.util.UUID;

@Data
public class JobInfo implements IdentifiedDataSerializable {
    private Long initializationTimestamp;

    private com.hazelcast.internal.serialization.Data jobImmutableInformation;

    private UUID runId;

    // A reservation has never initialized or deployed work. Only its creator can publish it.
    private UUID reservingMaster;

    public JobInfo() {}

    /** Original constructor for records without a persisted run identity. */
    public JobInfo(Long initializationTimestamp, com.hazelcast.internal.serialization.Data data) {
        this(initializationTimestamp, data, null);
    }

    public JobInfo(Long timestamp, com.hazelcast.internal.serialization.Data data, UUID runId) {
        this.initializationTimestamp = timestamp;
        this.jobImmutableInformation = data;
        this.runId = runId;
    }

    /** The pending value and the published value have the same immutable run identity. */
    public JobInfo reserveFor(UUID masterActivation) {
        JobInfo reservation =
                new JobInfo(
                        initializationTimestamp,
                        jobImmutableInformation,
                        java.util.Objects.requireNonNull(runId));
        reservation.reservingMaster = java.util.Objects.requireNonNull(masterActivation);
        return reservation;
    }

    /** Fresh submissions, including savepoint starts, never inherit another run's authority. */
    public static JobInfo newRun(long timestamp, com.hazelcast.internal.serialization.Data data) {
        return new JobInfo(timestamp, data, UUID.randomUUID());
    }

    public JobRunIdentity identity() {
        return new JobRunIdentity(initializationTimestamp, runId);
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
        identity().write(out);
        if (runId != null) {
            out.writeObject(reservingMaster);
        }
        IOUtil.writeData(out, jobImmutableInformation);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        JobRunIdentity identity = JobRunIdentity.read(in);
        initializationTimestamp = identity.getInitializationTimestamp();
        runId = identity.getRunId();
        reservingMaster = runId == null ? null : in.readObject();
        jobImmutableInformation = IOUtil.readData(in);
    }
}
