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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.engine.common.config.JobSettings;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.InvalidJobDefinitionException;
import org.apache.seatunnel.engine.core.parse.JobDefinitionParser;
import org.apache.seatunnel.engine.core.parse.JobPlan;
import org.apache.seatunnel.engine.core.parse.JobPluginClasspathHelper;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;

/** Plans jobs on a cluster member using its local connector jars, metadata and class loaders. */
public final class MemberJobPlanner {
    private MemberJobPlanner() {}

    /** Loads the requested restore point before discovering connectors or constructing actions. */
    public static JobPlan plan(
            EngineMember member,
            JobSettings settings,
            Config definition,
            long jobId,
            RestoreMode mode,
            Long restoreSourceJobId,
            Supplier<List<JobPipelineCheckpointData>> loadCheckpoints) {
        settings.setJobContext(new JobContext(jobId));
        List<JobPipelineCheckpointData> checkpoints = Collections.emptyList();
        if (mode.isRestore()) {
            checkpoints = loadCheckpoints.get();
            if (checkpoints == null || checkpoints.isEmpty()) {
                throw new IllegalArgumentException(
                        "No checkpoint found for jobId="
                                + jobId
                                + ", restoreMode="
                                + mode
                                + ", restoreSourceJobId="
                                + restoreSourceJobId);
            }
        }
        JobDefinitionParser parser =
                new JobDefinitionParser(
                        definition,
                        new IdGenerator(),
                        settings,
                        new ArrayList<>(JobPluginClasspathHelper.installedPluginJars()),
                        mode.isRestore(),
                        checkpoints,
                        member.getSeaTunnelConfig().getEngineConfig().getMetadataConfig());
        try {
            return parser.parseJobGraph(member.getClassLoaderService());
        } catch (InvalidJobDefinitionException invalid) {
            throw member.getMemberBindings().jobDefinitionFailure(invalid);
        }
    }
}
