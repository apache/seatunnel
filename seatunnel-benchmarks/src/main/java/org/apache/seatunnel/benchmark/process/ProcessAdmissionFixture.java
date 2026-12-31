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

package org.apache.seatunnel.benchmark.process;

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.resource.process.admission.ProcessAdmission;
import org.apache.seatunnel.resource.process.allocation.JobAllocation;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSampler;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Model jobs with reserved slots and a fresh load sample without launching their executors.
 * Sampling and initial slot assignment happen before timing.
 */
public final class ProcessAdmissionFixture {
    private static final int HEAP_MB = 128;
    private final ProcessAdmission admission;
    private final Map<Long, JobAllocation> jobs = new HashMap<>();
    private final long nextJob;

    public ProcessAdmissionFixture(int activeJobs) {
        if (activeJobs < 1) {
            throw new IllegalArgumentException("At least one reusable job is required");
        }
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(Math.addExact(activeJobs, 1));
        config.setJobProcessHeapMb(HEAP_MB);
        config.setWorkerLoadMaxSampleAgeMs(600_000);
        config.setWorkerLoadMaxSystemCpuUsage(1);
        config.setWorkerLoadMaxSystemMemoryUsage(1);
        config.setWorkerLoadMaxJvmHeapUsage(1);
        config.setWorkerLoadMaxDiskUsage(1);
        nextJob = activeJobs + 1L;
        admission = new ProcessAdmission(config, "benchmark", Optional.empty());
        IpcSettings settings = admission.settings(HEAP_MB);
        for (long id = 1; id <= activeJobs; id++) {
            JobAllocation job = new JobAllocation(id, 2, null, null, HEAP_MB, settings);
            if (!job.reserveSlot("slot-" + id)) {
                throw new IllegalStateException("Could not reserve a slot for job " + id);
            }
            ReflectionUtils.setField(job, "readyAt", System.nanoTime());
            jobs.put(id, job);
        }
        try {
            admission.update(new WorkerLoadSampler(Optional.empty()).sample());
        } catch (IOException e) {
            throw new IllegalStateException("Cannot sample worker load", e);
        }
        admitNewJob();
        reuseJob();
    }

    public boolean admitNewJob() {
        return requireAccepted(nextJob);
    }

    public boolean reuseJob() {
        return requireAccepted(1L);
    }

    private boolean requireAccepted(long id) {
        boolean accepted = admission.accept(jobs, id, HEAP_MB);
        if (!accepted) {
            throw new IllegalStateException("Expected resource admission for job " + id);
        }
        return true;
    }
}
