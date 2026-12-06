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

import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.io.Serializable;
import java.util.Objects;

/**
 * Typed key for the per-group current state {@code Group(jobRunId, TaskGroupLocation)} stored in
 * {@code Constant.IMAP_METRICS_GROUP_STATE} alongside {@link ExecutionReceiptKey}.
 */
public class GroupStateKey implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    private String jobRunId;
    private TaskGroupLocation taskGroupLocation;

    /** Default constructor required by Hazelcast serialization. */
    public GroupStateKey() {}

    /**
     * Creates a typed group-state key.
     *
     * @param jobRunId owning job run identifier
     * @param taskGroupLocation logical task group location
     */
    public GroupStateKey(String jobRunId, TaskGroupLocation taskGroupLocation) {
        this.jobRunId = jobRunId;
        this.taskGroupLocation = taskGroupLocation;
    }

    public String getJobRunId() {
        return jobRunId;
    }

    public TaskGroupLocation getTaskGroupLocation() {
        return taskGroupLocation;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.GROUP_STATE_KEY;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(jobRunId);
        out.writeObject(taskGroupLocation);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.jobRunId = in.readString();
        this.taskGroupLocation = in.readObject();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        GroupStateKey that = (GroupStateKey) o;
        return Objects.equals(jobRunId, that.jobRunId)
                && Objects.equals(taskGroupLocation, that.taskGroupLocation);
    }

    @Override
    public int hashCode() {
        return Objects.hash(jobRunId, taskGroupLocation);
    }

    @Override
    public String toString() {
        return "GroupStateKey{jobRunId='"
                + jobRunId
                + "', taskGroupLocation="
                + taskGroupLocation
                + '}';
    }
}
