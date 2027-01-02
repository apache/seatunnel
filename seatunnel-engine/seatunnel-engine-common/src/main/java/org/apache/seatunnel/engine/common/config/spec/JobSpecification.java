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

package org.apache.seatunnel.engine.common.config.spec;

import lombok.Getter;

import java.io.Serializable;
import java.util.UUID;

/** One native execution with its unexpanded job document and optional historical checkpoint ID. */
@Getter
public final class JobSpecification implements Serializable {
    private static final long serialVersionUID = 1L;
    private final long jobId;
    /** May contain credentials. Never include this field in diagnostics. */
    private final String jobConfig;

    private final Long restoreJobId;

    public JobSpecification(long jobId, String jobConfig, Long restoreJobId) {
        if (jobConfig == null || jobConfig.isBlank()) {
            throw new IllegalArgumentException("Application job configuration must not be blank");
        }
        if (jobId <= 0 || (restoreJobId != null && restoreJobId <= 0)) {
            throw new IllegalArgumentException("Application job IDs must be positive");
        }
        if (restoreJobId != null && restoreJobId == jobId) {
            throw new IllegalArgumentException(
                    "--job-id must differ from --restore-job-id to preserve the source checkpoint");
        }
        this.jobId = jobId;
        this.jobConfig = jobConfig;
        this.restoreJobId = restoreJobId;
    }

    /** Only a confirmed native savepoint may resume under the original execution ID. */
    public JobSpecification resumeFromSavepoint() {
        return new JobSpecification(this);
    }

    private JobSpecification(JobSpecification saved) {
        this.jobId = saved.jobId;
        this.jobConfig = saved.jobConfig;
        this.restoreJobId = saved.jobId;
    }

    /** Allocates a positive execution ID once per fresh submission. */
    public static long newJobId() {
        return (UUID.randomUUID().getMostSignificantBits() & Long.MAX_VALUE) | 1L;
    }
}
