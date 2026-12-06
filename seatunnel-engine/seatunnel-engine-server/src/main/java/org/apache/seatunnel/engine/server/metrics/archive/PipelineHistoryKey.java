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

package org.apache.seatunnel.engine.server.metrics.archive;

import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.io.Serializable;
import java.util.Objects;

/**
 * Typed key for {@code History(jobRunId, pipelineId)} stored in {@code
 * Constant.IMAP_METRICS_PIPELINE_ARCHIVE} alongside {@link PipelineWorkKey}.
 */
public class PipelineHistoryKey implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    private String jobRunId;
    private int pipelineId;

    /** Default constructor required by Hazelcast serialization. */
    public PipelineHistoryKey() {}

    /**
     * Creates a typed pipeline history key.
     *
     * @param jobRunId owning job run identifier
     * @param pipelineId pipeline identifier
     */
    public PipelineHistoryKey(String jobRunId, int pipelineId) {
        this.jobRunId = jobRunId;
        this.pipelineId = pipelineId;
    }

    public String getJobRunId() {
        return jobRunId;
    }

    public int getPipelineId() {
        return pipelineId;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.PIPELINE_HISTORY_KEY;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(jobRunId);
        out.writeInt(pipelineId);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.jobRunId = in.readString();
        this.pipelineId = in.readInt();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PipelineHistoryKey that = (PipelineHistoryKey) o;
        return pipelineId == that.pipelineId && Objects.equals(jobRunId, that.jobRunId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(jobRunId, pipelineId);
    }

    @Override
    public String toString() {
        return "PipelineHistoryKey{jobRunId='" + jobRunId + "', pipelineId=" + pipelineId + '}';
    }
}
