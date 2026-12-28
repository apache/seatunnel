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

import java.util.Locale;

/**
 * How workers are assigned to jobs in one cluster.
 *
 * <p>The mode is a cluster-wide startup setting: a cluster runs either entirely with shared workers
 * or entirely with dedicated per-job workers. {@link #DEDICATED} requires a control plane that can
 * launch workers on behalf of one job; see {@link
 * org.apache.seatunnel.engine.common.runtime.ControlPlaneCapabilities}.
 */
public enum WorkerMode {
    /** Every job schedules its tasks on the cluster's long-lived workers. */
    SHARED,
    /**
     * Each job runs only on workers launched for that job; long-lived workers act as local agents
     * and do not expose slots.
     */
    DEDICATED;

    /**
     * Parses a case-insensitive configuration value.
     *
     * @param value configured value
     * @return matching mode
     * @throws IllegalArgumentException when the value is not a known mode
     */
    public static WorkerMode fromString(String value) {
        if (value == null) {
            throw new IllegalArgumentException("worker-mode must not be null");
        }
        try {
            return valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "Unsupported worker-mode '" + value + "'; expected one of SHARED or DEDICATED",
                    e);
        }
    }
}
