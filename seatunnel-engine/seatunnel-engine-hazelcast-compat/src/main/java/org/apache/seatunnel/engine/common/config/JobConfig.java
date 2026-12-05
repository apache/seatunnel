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

package org.apache.seatunnel.engine.common.config;

import org.apache.seatunnel.engine.common.serializeable.ConfigDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

/** The serialized job configuration accepted by 3.1 clients and cluster members. */
public class JobConfig extends JobSettings implements IdentifiedDataSerializable {
    /**
     * Adapts the locally validated CLI request before its transient sample options are consumed.
     */
    public static JobConfig forSubmission(JobSettings settings) {
        if (settings instanceof JobConfig) {
            return (JobConfig) settings;
        }
        JobConfig job = new JobConfig();
        job.setName(settings.getName());
        job.setJobContext(settings.getJobContext());
        job.setEnvOptions(settings.getEnvOptions());
        if (settings.isDryRunSample()) {
            SampleDryRunOptions.configure(
                    job, settings.getDryRunSampleLimit(), settings.isDryRunSamplePrintData());
        }
        return job;
    }

    @Override
    public int getFactoryId() {
        return ConfigDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ConfigDataSerializerHook.JOB_CONFIG;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(getName());
        out.writeObject(getJobContext());
        out.writeObject(getEnvOptions());
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        setName(in.readString());
        setJobContext(in.readObject());
        setEnvOptions(in.readObject());
    }
}
