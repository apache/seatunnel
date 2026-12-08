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

package org.apache.seatunnel.engine.server.common.statestore.slot;

import org.apache.seatunnel.engine.server.common.statestore.IterableStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import java.util.Map;
import java.util.function.BiConsumer;

/**
 * Store for the slots each pipeline currently owns.
 *
 * <p>A key is a pipeline location and the value maps every task group of that pipeline to the slot
 * it runs in. The master writes it when a pipeline is deployed and workers read it to find where a
 * task group lives; after a master failover the new master reuses the recorded slots instead of
 * allocating new ones, so the store is authoritative.
 */
public interface SlotProfileStateStore
        extends IterableStateStore<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> {

    /**
     * Visits every pipeline and its owned slots.
     *
     * <p>Worker discovery for metrics and task-group checks only need the recorded values, so the
     * backend may iterate without materializing the entry set.
     *
     * @param action consumer of the pipeline location and its owned slots
     */
    default void forEach(BiConsumer<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> action) {
        entrySet().forEach(entry -> action.accept(entry.getKey(), entry.getValue()));
    }
}
