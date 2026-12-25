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

package org.apache.seatunnel.api.common;

import org.apache.seatunnel.api.configuration.RuntimeJobConfig;
import org.apache.seatunnel.api.source.SeaTunnelJobAware;
import org.apache.seatunnel.common.constants.JobMode;

import lombok.AccessLevel;
import lombok.Getter;

import java.io.Serializable;
import java.util.UUID;

/** This class is used to store the context of the job. e.g. the job id, job mode ...etc. */
@Getter
public final class JobContext implements Serializable {

    private static final long serialVersionUID = -1L;

    private JobMode jobMode;
    private boolean enableCheckpoint;
    private final String jobId;

    // Only plugins that explicitly retain the view should ship it to workers.
    @Getter(AccessLevel.NONE)
    private final transient RuntimeJobConfig runtimeJobConfig;

    /** Creates the shared context for processors building a new job graph. */
    public static JobContext forSubmission(RuntimeJobConfig runtimeJobConfig) {
        return new JobContext(UUID.randomUUID().toString().replace("-", ""), runtimeJobConfig);
    }

    /** Supplies the view before the plugin is serialized, leaving legacy contexts unchanged. */
    public void bindRuntimeJobConfig(SeaTunnelJobAware plugin) {
        if (runtimeJobConfig != null) {
            plugin.setRuntimeJobConfig(runtimeJobConfig);
        }
    }

    public JobContext() {
        this(UUID.randomUUID().toString().replace("-", ""), null);
    }

    public JobContext(Long jobId) {
        this(String.valueOf(jobId), null);
    }

    private JobContext(String jobId, RuntimeJobConfig runtimeJobConfig) {
        this.jobId = jobId;
        this.runtimeJobConfig = runtimeJobConfig;
    }

    public JobContext setJobMode(JobMode jobMode) {
        this.jobMode = jobMode;
        return this;
    }

    public JobContext setEnableCheckpoint(boolean enableCheckpoint) {
        this.enableCheckpoint = enableCheckpoint;
        return this;
    }
}
