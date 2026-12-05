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

package org.apache.seatunnel.engine.server.task.record;

import org.apache.seatunnel.engine.server.execution.TaskLocation;

import java.util.Set;

/**
 * A control marker carried with records through a pipeline. Tasks align the marker across inputs
 * before applying its snapshot or shutdown instructions.
 */
public interface Barrier {
    /** Reserved ID of the terminal checkpoint issued when the pipeline is ready to close. */
    Long PREPARE_CLOSE_BARRIER_ID = Long.MAX_VALUE;

    /** Returns the ID used to correlate this marker across tasks. */
    long getId();

    /** Returns whether an aligned task must snapshot its state for this barrier. */
    boolean snapshot();

    /** Returns whether this barrier requests preparation for task closure. */
    boolean prepareClose();

    /**
     * Returns whether the supplied task should prepare to close. The default applies the barrier's
     * group-wide decision to every task.
     */
    default boolean prepareClose(TaskLocation task) {
        return prepareClose();
    }

    /**
     * Returns the tasks already closed when the marker was created. Downstream tasks use this set
     * when determining which upstream participants can still deliver a barrier.
     */
    Set<TaskLocation> closedTasks();
}
