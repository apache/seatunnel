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

package org.apache.seatunnel.engine.store;

import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import java.io.Serializable;
import java.nio.file.Path;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.ToLongFunction;

/**
 * Opens the member-local store of worker metric reports for one coordinator term. Worker reports
 * rebuild these snapshots after a change of coordinator.
 */
public interface TaskMetricsStoreProvider {
    /** Returns the stable identifier of this task metric store implementation. */
    String identifier();

    /**
     * Opens snapshots for the named term in a directory dedicated to this store. Reopening the same
     * directory and term can recover earlier reports. A different term must start with an empty
     * view. The caller closes the previous handle before opening a new one.
     *
     * @param directory member-local data directory for task metrics
     * @param term identifier for this tenure of the active coordinator
     * @param group extracts the job, pipeline and task group from a task key
     * @param taskId extracts the task identity within its group
     * @return the snapshot store owned by this coordinator
     */
    <T, V extends Serializable> TaskMetricsStore<T, V> open(
            Path directory,
            UUID term,
            Function<T, TaskGroupLocation> group,
            ToLongFunction<T> taskId);
}
