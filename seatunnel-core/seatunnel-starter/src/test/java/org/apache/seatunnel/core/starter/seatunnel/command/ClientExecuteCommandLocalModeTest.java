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

package org.apache.seatunnel.core.starter.seatunnel.command;

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.core.HazelcastInstance;

/** Verifies the server that {@link ClientExecuteCommand} starts for a job in local mode. */
public class ClientExecuteCommandLocalModeTest {

    /**
     * The local server is not started by the server starter, so it has to publish the configured
     * worker name itself. Without the name the worker is known by its address and is not a member
     * of the worker groups that list it by name.
     */
    @Test
    public void testLocalServerPublishesTheConfiguredWorkerName() {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnableDynamicPort(true);
        seaTunnelConfig.getEngineConfig().setWorkerName("local-worker");

        HazelcastInstance server =
                ClientExecuteCommand.createServerInLocal(
                        ServerExecuteCommandTest.getClusterName(
                                "ClientExecuteCommandLocalModeTest"),
                        seaTunnelConfig);
        try {
            Assertions.assertEquals(
                    "local-worker",
                    server.getCluster()
                            .getLocalMember()
                            .getAttribute(Constant.WORKER_NAME_ATTRIBUTE));
        } finally {
            server.shutdown();
        }
    }
}
