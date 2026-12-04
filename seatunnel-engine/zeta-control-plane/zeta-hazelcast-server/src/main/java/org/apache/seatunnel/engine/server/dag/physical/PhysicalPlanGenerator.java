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

import org.apache.seatunnel.engine.common.config.server.QueueType;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointPlan;
import org.apache.seatunnel.engine.server.dag.execution.ExecutionPlan;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastJobStateStore;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastStateTimestampStateStore;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.NonNull;

import java.util.Map;
import java.util.concurrent.ExecutorService;

/** 3.1.0 entry point for integrations constructing a physical plan with Hazelcast maps. */
public class PhysicalPlanGenerator {
    private final PhysicalPlanBuilder builder;

    /** Entry point retained for callers compiled against SeaTunnel 3.1.0. */
    @Deprecated
    public PhysicalPlanGenerator(
            @NonNull ExecutionPlan executionPlan,
            @NonNull NodeEngine nodeEngine,
            @NonNull JobImmutableInformation jobImmutableInformation,
            long initializationTimestamp,
            @NonNull ExecutorService executorService,
            @NonNull ClassLoaderService classLoaderService,
            @NonNull FlakeIdGenerator flakeIdGenerator,
            @NonNull IMap runningJobStateIMap,
            @NonNull IMap runningJobStateTimestampsStore,
            @NonNull QueueType queueType) {
        builder =
                new PhysicalPlanBuilder(
                        executionPlan,
                        PhysicalVertex.factory(nodeEngine),
                        jobImmutableInformation,
                        initializationTimestamp,
                        executorService,
                        classLoaderService,
                        flakeIdGenerator::newId,
                        new HazelcastJobStateStore(runningJobStateIMap),
                        new HazelcastStateTimestampStateStore(runningJobStateTimestampsStore),
                        queueType);
    }

    public Tuple2<PhysicalPlan, Map<Integer, CheckpointPlan>> generate() {
        return PlanUtils.legacyResult(builder.generate());
    }
}
