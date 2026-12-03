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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterConfigurationValidatorTest {

    @Test
    void sharedModeIsAcceptedByHazelcastControlPlane() {
        EngineConfig config = new EngineConfig();
        config.setWorkerMode(WorkerMode.SHARED);

        assertDoesNotThrow(() -> ClusterConfigurationValidator.validate(config));
    }

    @Test
    void dedicatedModeIsRejectedByHazelcastControlPlane() {
        EngineConfig config = new EngineConfig();
        config.setWorkerMode(WorkerMode.DEDICATED);

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> ClusterConfigurationValidator.validate(config));

        assertTrue(failure.getMessage().contains("worker-mode=dedicated"));
        assertTrue(failure.getMessage().contains("hazelcast"));
        assertTrue(failure.getMessage().contains("shared workers"));
    }

    @Test
    void dedicatedModeIsAcceptedWhenControlPlaneDeclaresSupport() {
        EngineConfig config = new EngineConfig();
        config.setWorkerMode(WorkerMode.DEDICATED);
        config.setControlPlaneCapabilities(ControlPlaneCapabilities.RAFT);

        assertDoesNotThrow(() -> ClusterConfigurationValidator.validate(config));
    }

    @Test
    void localModeIgnoresWorkerMode() {
        EngineConfig config = new EngineConfig();
        config.setMode(ExecutionMode.LOCAL);
        config.setWorkerMode(WorkerMode.DEDICATED);

        assertDoesNotThrow(() -> ClusterConfigurationValidator.validate(config));
    }
}
