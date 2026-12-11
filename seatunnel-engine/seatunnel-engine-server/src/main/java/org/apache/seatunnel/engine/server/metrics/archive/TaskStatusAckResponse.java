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
 * <p>Decouples task state-machine progression ({@link StateAck}) from execution-scoped terminal
 * metrics sample receipt ({@link SampleAck}) so workers retry only unacknowledged channels and
 * release sample memory immediately once {@code sampleAck} reaches a terminal state.
 */
public class TaskStatusAckResponse implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    /** Explicit acknowledgement codes for the task state-machine notification channel. */
    public enum StateAck {
        APPLIED(true),
        ALREADY_APPLIED(true),
        STALE_EXECUTION(true),
        JOB_EXPIRED(true),
        RETRY_LATER(false);

        private final boolean terminal;

        StateAck(boolean terminal) {
            this.terminal = terminal;
        }

        public boolean isTerminal() {
            return terminal;
        }
    }

    /** Explicit acknowledgement codes for the terminal metrics sample receipt channel. */
    public enum SampleAck {
        ACCEPTED(true),
        ALREADY_RECORDED(true),
        STALE_EXECUTION(true),
        CONFLICT(true),
        RETRY_LATER(false);

        private final boolean terminal;

        SampleAck(boolean terminal) {
            this.terminal = terminal;
        }

        public boolean isTerminal() {
            return terminal;
        }
    }

    private StateAck stateAck;
    private SampleAck sampleAck;
    private String detail;

    /** Default constructor required by Hazelcast serialization. */
    public TaskStatusAckResponse() {}

    /**
     * Creates a dual-channel acknowledgement response.
     *
     * @param stateAck acknowledgement for the task state channel
     * @param sampleAck acknowledgement for the terminal metrics sample channel
     * @param detail optional bounded diagnostic message
     */
    public TaskStatusAckResponse(StateAck stateAck, SampleAck sampleAck, String detail) {
        this.stateAck = stateAck;
        this.sampleAck = sampleAck;
        this.detail = detail;
    }

    public StateAck getStateAck() {
        return stateAck;
    }

    public SampleAck getSampleAck() {
        return sampleAck;
    }

    public String getDetail() {
        return detail;
    }

    public boolean isFullyAcknowledged() {
        return stateAck != null
                && stateAck.isTerminal()
                && sampleAck != null
                && sampleAck.isTerminal();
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
        this.stateAck = stateName == null ? null : StateAck.valueOf(stateName);
        String sampleName = in.readString();
        this.sampleAck = sampleName == null ? null : SampleAck.valueOf(sampleName);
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
