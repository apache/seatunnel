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

package org.apache.seatunnel.engine.common.config;

import org.apache.seatunnel.engine.common.config.server.WorkerMode;
import org.apache.seatunnel.engine.common.runtime.ControlPlaneCapabilities;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;

/**
 * Rejects cluster configurations the selected control plane cannot honour.
 *
 * <p>The check uses control-plane capabilities rather than its concrete type, so adding another
 * backend does not change this class. Startup fails loudly instead of silently falling back:
 * running a cluster in shared mode after an operator asked for dedicated workers would hide that
 * jobs are not isolated.
 */
public final class ClusterConfigurationValidator {
    private ClusterConfigurationValidator() {}

    /**
     * Validates the engine configuration before any cluster member starts.
     *
     * <p>Local mode runs a single process, does not read {@code worker-mode}, and performs no
     * worker provisioning, so it is never rejected here.
     *
     * @param engineConfig parsed engine configuration
     * @throws IllegalStateException when dedicated workers are requested but unsupported
     */
    public static void validate(EngineConfig engineConfig) {
        if (engineConfig.getMode() == ExecutionMode.LOCAL) {
            return;
        }
        if (engineConfig.getWorkerMode() != WorkerMode.DEDICATED) {
            return;
        }
        ControlPlaneCapabilities capabilities = engineConfig.getControlPlaneCapabilities();
        if (!capabilities.supportsDedicatedWorkers()) {
            throw new IllegalStateException(
                    "worker-mode=dedicated requires a control plane that can launch workers for a "
                            + "single job, but the "
                            + capabilities.name()
                            + " control plane provides only shared workers. "
                            + "Set seatunnel.engine.worker-mode to shared, or select the Raft "
                            + "control plane once it is available.");
        }
    }
}
