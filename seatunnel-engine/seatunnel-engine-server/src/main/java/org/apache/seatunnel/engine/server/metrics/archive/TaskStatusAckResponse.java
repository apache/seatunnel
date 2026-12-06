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
 * Dual-channel acknowledgement returned by {@code NotifyTaskStatusOperation}.
 *
 * <p>Decouples scheduling state delivery from terminal metrics sample delivery so a late sample can
 * still be accepted after the owning JobMaster has exited or a new run for the same jobId has
 * started.
 */
public class TaskStatusAckResponse implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    /** Acknowledgement for the task execution state channel. */
    private TaskStatusStateAck stateAck;

    /** Acknowledgement for the terminal metrics sample channel. */
    private TaskStatusSampleAck sampleAck;

    /** Optional bounded diagnostic message explaining rejections or conflicts. */
    private String detail;

    /** Default constructor required by Hazelcast serialization. */
    public TaskStatusAckResponse() {}

    /**
     * Creates a dual-channel acknowledgement response.
     *
     * @param stateAck acknowledgement for the state channel
     * @param sampleAck acknowledgement for the sample channel
     * @param detail optional diagnostic detail
     */
    public TaskStatusAckResponse(
            TaskStatusStateAck stateAck, TaskStatusSampleAck sampleAck, String detail) {
        this.stateAck = stateAck;
        this.sampleAck = sampleAck;
        this.detail = detail;
    }

    public TaskStatusStateAck getStateAck() {
        return stateAck;
    }

    public TaskStatusSampleAck getSampleAck() {
        return sampleAck;
    }

    public String getDetail() {
        return detail;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.TASK_STATUS_ACK_RESPONSE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(stateAck == null ? null : stateAck.name());
        out.writeString(sampleAck == null ? null : sampleAck.name());
        out.writeString(detail);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        String stateName = in.readString();
        this.stateAck = stateName == null ? null : TaskStatusStateAck.valueOf(stateName);
        String sampleName = in.readString();
        this.sampleAck = sampleName == null ? null : TaskStatusSampleAck.valueOf(sampleName);
        this.detail = in.readString();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        TaskStatusAckResponse that = (TaskStatusAckResponse) o;
        return stateAck == that.stateAck
                && sampleAck == that.sampleAck
                && Objects.equals(detail, that.detail);
    }

    @Override
    public int hashCode() {
        return Objects.hash(stateAck, sampleAck, detail);
    }

    @Override
    public String toString() {
        return "TaskStatusAckResponse{"
                + "stateAck="
                + stateAck
                + ", sampleAck="
                + sampleAck
                + ", detail='"
                + detail
                + '\''
                + '}';
    }
}
