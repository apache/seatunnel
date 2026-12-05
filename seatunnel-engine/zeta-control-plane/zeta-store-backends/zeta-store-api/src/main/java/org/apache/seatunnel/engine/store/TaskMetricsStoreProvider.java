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

/** Opens the active coordinator's local snapshot store. A new coordinator term starts empty. */
public interface TaskMetricsStoreProvider extends CoordinatorStoreProvider {
    /**
     * The task group and task ID together identify a snapshot, including across worker restarts.
     */
    <T, V extends Serializable> TaskMetricsStore<T, V> open(
            Path directory,
            UUID term,
            Function<T, TaskGroupLocation> group,
            ToLongFunction<T> taskId);
}
