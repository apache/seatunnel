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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.trace.TaskMappingBuilder;

import java.util.function.LongFunction;
import java.util.function.Supplier;

/** Reads task mappings from the active coordinator. */
public class TraceTaskMappingService {
    private final Supplier<EngineMember> localCoordinator;
    private final LongFunction<String> remoteMapping;

    public TraceTaskMappingService(
            Supplier<EngineMember> localCoordinator, LongFunction<String> remoteMapping) {
        this.localCoordinator = localCoordinator;
        this.remoteMapping = remoteMapping;
    }

    public String getJobTaskMappingJson(long jobId) {
        EngineMember coordinator = localCoordinator.get();
        return coordinator == null
                ? remoteMapping.apply(jobId)
                : JsonUtils.toJsonString(TaskMappingBuilder.build(coordinator, jobId));
    }
}
