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
import java.util.Collection;
import java.util.Map;

/**
 * Tasks deployed together to a single worker allocation. Task IDs address members within the group,
 * while its location identifies the group across the cluster.
 */
public interface TaskGroup extends Serializable {

    /** Returns the job, pipeline and group identity used for deployment and state reports. */
    TaskGroupLocation getTaskGroupLocation();

    /** Initializes the deployed group before its tasks start running. */
    void init();

    /** Returns the tasks belonging to this deployment. */
    Collection<Task> getTasks();

    /**
     * Looks up a task by its ID within this group, or returns null if the group does not contain
     * it.
     */
    <T extends Task> T getTask(long taskID);

    /** Assigns each task the execution context keyed by its task ID. */
    void setTasksContext(Map<Long, TaskExecutionContext> taskExecutionContextMap);

    /** Returns the execution group type used by the worker. */
    TaskGroupType getTaskGroupType();
}
