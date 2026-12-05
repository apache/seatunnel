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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/** Resource allocation entry points for scheduling integrations compiled against 3.1.0. */
@Deprecated
public class ResourceUtils {
    private static final Logger LOGGER = LoggerFactory.getLogger(ResourceUtils.class);

    public static Map<TaskGroupLocation, SlotProfile> applyResourceForPipeline(
            JobMaster master, SubPlan plan) {
        Map<TaskGroupLocation, SlotProfile> slots = new HashMap<>();
        PipelineSlotAllocator.applyResourceForPipeline(master, plan)
                .forEach((group, slot) -> slots.put(group, SlotProfile.forWire(slot)));
        return slots;
    }

    public static CompletableFuture<SlotProfile> applyResourceForTask(
            ResourceManager resources, PhysicalVertex task, Map<String, String> tags) {
        long jobId = task.getTaskGroupLocation().getJobId();
        try {
            return resources.applyResource(jobId, new ResourceProfile(), tags);
        } catch (NoEnoughResourceException unavailable) {
            LOGGER.error(
                    "Job Resource not enough, jobId: {}, message: {}",
                    jobId,
                    ExceptionUtils.getMessage(unavailable));
            return null;
        }
    }
}
