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

import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.core.serializable.LegacyJobTypeIds;
import org.apache.seatunnel.engine.store.JobRegistration;

import com.hazelcast.internal.nio.IOUtil;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.AllArgsConstructor;
import lombok.Data;

import java.io.IOException;

@AllArgsConstructor
@Data
public class JobInfo implements JobRegistration, IdentifiedDataSerializable {
    private Long initializationTimestamp;

    private com.hazelcast.internal.serialization.Data jobImmutableInformation;

    public JobInfo() {}

    /** Creates the 3.1 persistence envelope for the encoded job deployment. */
    public static JobInfo fromDeployment(long timestamp, byte[] deployment) {
        return new JobInfo(timestamp, HazelcastDeploymentPayloadCodec.data(deployment));
    }

    /** Returns the deployment bytes to decode with the owning member's payload codec. */
    public byte[] deploymentBytes() {
        return HazelcastDeploymentPayloadCodec.bytes(jobImmutableInformation);
    }

    @Override
    public int getFactoryId() {
        return LegacyJobTypeIds.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return LegacyJobTypeIds.JOB_INFO;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(initializationTimestamp);
        IOUtil.writeData(out, jobImmutableInformation);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        initializationTimestamp = in.readLong();
        jobImmutableInformation = IOUtil.readData(in);
    }
}
