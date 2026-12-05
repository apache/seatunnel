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

package org.apache.seatunnel.engine.server.execution;

import java.io.Serializable;
import java.util.Objects;

public class TaskLocation implements Serializable {

    private static final long serialVersionUID = 6110992751648086856L;

    private TaskGroupLocation taskGroupLocation;
    private long taskID;
    private int index;

    private static final long SUB_PIPELINE_ID_FACTORY = 10000L * 10000L * 10000L;
    private static final long GROUP_ID_FACTOR = 10000L * 10000L;
    private static final long TASK_GROUP_FACTOR = 10000L;

    public TaskLocation() {}

    public TaskLocation(
            TaskGroupLocation taskGroupLocation, long taskInGroupIndex, int taskParallelismIndex) {
        this.taskGroupLocation = taskGroupLocation;
        this.taskID =
                taskGroupLocation.getPipelineId() * SUB_PIPELINE_ID_FACTORY
                        + taskGroupLocation.getTaskGroupId() * GROUP_ID_FACTOR
                        + taskInGroupIndex * TASK_GROUP_FACTOR
                        + taskParallelismIndex;
        this.index = taskParallelismIndex;
    }

    /** Reconstructs the stored task ID without recomputing it from a current plan. */
    protected final TaskLocation copy() {
        TaskLocation value = new TaskLocation();
        value.restore(taskGroupLocation, taskID, index);
        return value;
    }

    protected final void restore(TaskGroupLocation group, long taskId, int index) {
        this.taskGroupLocation = group;
        this.taskID = taskId;
        this.index = index;
    }

    public TaskGroupLocation getTaskGroupLocation() {
        return taskGroupLocation;
    }

    public long getJobId() {
        return taskGroupLocation.getJobId();
    }

    public int getPipelineId() {
        return taskGroupLocation.getPipelineId();
    }

    public long getTaskID() {
        return taskID;
    }

    public long getTaskVertexId() {
        return taskID;
    }

    public int getTaskIndex() {
        return index;
    }

    public void setTaskGroupLocation(TaskGroupLocation taskGroupLocation) {
        this.taskGroupLocation = taskGroupLocation;
    }

    public void setTaskID(long taskID) {
        this.taskID = taskID;
    }

    @Override
    public String toString() {
        return "TaskLocation{"
                + "taskGroupLocation="
                + taskGroupLocation
                + ", taskID="
                + taskID
                + ", index="
                + index
                + '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof TaskLocation)) {
            return false;
        }
        TaskLocation that = (TaskLocation) o;
        return taskID == that.taskID && Objects.equals(taskGroupLocation, that.taskGroupLocation);
    }

    @Override
    public int hashCode() {
        return (17 * 37 + Objects.hashCode(taskGroupLocation)) * 37 + Long.hashCode(taskID);
    }
}
