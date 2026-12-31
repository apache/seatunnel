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
import org.apache.seatunnel.resource.process.SeaTunnelProcessWorker;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.lease.WorkerOwnership;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSampler;

import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Constructor;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Benchmark-only access to the package-private admission decision. Model already observed jobs
 * without launching their executors. Sampling and initial slot assignment happen before timing.
 */
public final class ProcessAdmissionFixture {
    private static final int HEAP_MB = 128;
    private final MethodHandle accept;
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
        try {
            accept = prepareAdmission(config, activeJobs);
        } catch (ReflectiveOperationException | IOException e) {
            throw new IllegalStateException("Cannot prepare worker admission benchmark", e);
        }
        admitNewJob();
        reuseJob();
    }

    /** Resolve internal types once. The timed method invokes a bound (long, int) decision. */
    private MethodHandle prepareAdmission(EngineConfig config, int activeJobs)
            throws ReflectiveOperationException, IOException {
        String prefix = SeaTunnelProcessWorker.class.getPackageName() + ".";
        Class<?> type = Class.forName(prefix + "ProcessAdmission");
        Constructor<?> constructor =
                type.getDeclaredConstructor(EngineConfig.class, String.class, Optional.class);
        constructor.setAccessible(true);
        Object admission = constructor.newInstance(config, "benchmark", Optional.empty());
        Object settings =
                ReflectionUtils.invoke(
                        admission, "settings", new Class<?>[] {int.class}, new Object[] {HEAP_MB});

        Constructor<?> allocation =
                Class.forName(prefix + "JobAllocation")
                        .getDeclaredConstructor(
                                long.class,
                                int.class,
                                Class.forName(prefix + "TaskGroupReports"),
                                WorkerOwnership.class,
                                int.class,
                                IpcSettings.class);
        allocation.setAccessible(true);
        Map<Long, Object> jobs = new HashMap<>();
        for (long id = 1; id <= activeJobs; id++) {
            Object job = allocation.newInstance(id, 2, null, null, HEAP_MB, settings);
            if (!Boolean.TRUE.equals(ReflectionUtils.invoke(job, "reserveSlot", "slot-" + id))) {
                throw new IllegalStateException("Could not reserve a slot for job " + id);
            }
            ReflectionUtils.setField(job, "readyAt", System.nanoTime());
            jobs.put(id, job);
        }
        ReflectionUtils.invoke(
                admission, "update", new WorkerLoadSampler(Optional.empty()).sample());
        return MethodHandles.lookup()
                .unreflect(
                        ReflectionUtils.getDeclaredMethod(
                                        type, "accept", Map.class, long.class, int.class)
                                .orElseThrow(NoSuchMethodException::new))
                .bindTo(admission)
                .bindTo(jobs);
    }

    public boolean admitNewJob() {
        return requireAccepted(nextJob);
    }

    public boolean reuseJob() {
        return requireAccepted(1L);
    }

    private boolean requireAccepted(long id) {
        boolean accepted;
        try {
            accepted = (boolean) accept.invokeExact(id, HEAP_MB);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException("Cannot invoke worker admission", e);
        }
        if (!accepted) {
            throw new IllegalStateException("Expected resource admission for job " + id);
        }
        return true;
    }
}
