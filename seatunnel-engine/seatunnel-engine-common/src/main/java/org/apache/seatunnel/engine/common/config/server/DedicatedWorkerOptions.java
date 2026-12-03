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

package org.apache.seatunnel.engine.common.config.server;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

/**
 * Declares the cluster-level keys that govern dedicated per-job workers.
 *
 * <p>These keys are read only when {@code worker-mode} is {@code dedicated}; a shared cluster
 * ignores them, so the same {@code seatunnel.yaml} can move between the two modes without editing
 * the worker specification. The worker count is intentionally absent: it is derived from the slots
 * a job needs and the slots each worker exposes.
 */
public final class DedicatedWorkerOptions {
    public static final String PREFIX = "dedicated-worker.";

    private DedicatedWorkerOptions() {}

    public static final Option<WorkerMode> WORKER_MODE =
            Options.key("worker-mode")
                    .enumType(WorkerMode.class)
                    .defaultValue(WorkerMode.SHARED)
                    .withDescription(
                            "Cluster worker assignment mode. SHARED keeps the existing behaviour; "
                                    + "DEDICATED gives each job its own worker processes and requires "
                                    + "a control plane that supports per-job workers.");

    public static final Option<Integer> DEFAULT_MEMORY_MB =
            Options.key(PREFIX + "default-memory-mb")
                    .intType()
                    .defaultValue(2048)
                    .withDescription(
                            "Total memory in MiB for one dedicated worker, including JVM overhead.");

    public static final Option<Integer> DEFAULT_CPU_CORES =
            Options.key(PREFIX + "default-cpu-cores")
                    .intType()
                    .defaultValue(1)
                    .withDescription("CPU cores requested for one dedicated worker.");

    public static final Option<Integer> DEFAULT_SLOTS =
            Options.key(PREFIX + "default-slots")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "Fixed execution slots exposed by one dedicated worker. The number of "
                                    + "workers a job needs is derived from this value.");

    public static final Option<Long> STARTUP_TIMEOUT_MILLIS =
            Options.key(PREFIX + "startup-timeout-millis")
                    .longType()
                    .defaultValue(120000L)
                    .withDescription(
                            "Deadline in milliseconds for preparing a job's dedicated workers.");

    public static final Option<Integer> MAX_COUNT_PER_JOB =
            Options.key(PREFIX + "max-count-per-job")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Upper bound on the number of workers derived for one job. A job that "
                                    + "needs more is rejected instead of being silently truncated.");

    public static final Option<Integer> MAX_MEMORY_MB_PER_WORKER =
            Options.key(PREFIX + "max-memory-mb-per-worker")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Upper bound on the total memory of one dedicated worker. A resolved "
                                    + "specification above it is rejected.");

    public static final Option<Integer> MAX_MEMORY_MB_PER_HOST =
            Options.key(PREFIX + "max-memory-mb-per-host")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Upper bound on dedicated-worker memory placed on one host. When "
                                    + "unset, the agent's reported capacity is used.");

    public static final Option<Integer> MAX_CONCURRENT_LAUNCHES_PER_HOST =
            Options.key(PREFIX + "max-concurrent-launches-per-host")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "Maximum number of dedicated worker JVMs one agent launches at the "
                                    + "same time, limiting startup bursts on a host.");

    public static final Option<Long> RESTART_BACKOFF_MILLIS =
            Options.key(PREFIX + "restart-backoff-millis")
                    .longType()
                    .defaultValue(1000L)
                    .withDescription(
                            "Initial delay in milliseconds before replacing a dedicated worker "
                                    + "that exited. The delay doubles on every consecutive failure.");

    public static final Option<Long> RESTART_BACKOFF_MAX_MILLIS =
            Options.key(PREFIX + "restart-backoff-max-millis")
                    .longType()
                    .defaultValue(30000L)
                    .withDescription(
                            "Upper bound in milliseconds for the replacement backoff delay.");

    public static final Option<Integer> MAX_CONSECUTIVE_STARTUP_FAILURES =
            Options.key(PREFIX + "max-consecutive-startup-failures")
                    .intType()
                    .defaultValue(3)
                    .withDescription(
                            "Number of consecutive worker replacement failures after which the "
                                    + "job fails instead of retrying forever.");

    public static final Option<String> PORT_RANGE =
            Options.key(PREFIX + "port-range")
                    .stringType()
                    .defaultValue("0")
                    .withDescription(
                            "Inbound port range for dedicated workers. 0 lets the operating system "
                                    + "choose a free port; a restricted firewall may need a range.");
}
