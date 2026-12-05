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

package org.apache.seatunnel.resource.kubernetes.worker;

import org.apache.seatunnel.engine.common.config.ApplicationConfiguration;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.EngineYaml;
import org.apache.seatunnel.engine.common.config.MemberConfiguration;
import org.apache.seatunnel.engine.server.RunningSeaTunnelServer;
import org.apache.seatunnel.engine.server.ZetaMemberLauncher;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;

import lombok.extern.slf4j.Slf4j;

/** Starts one fixed-slot application worker without Kubernetes API access. */
@Slf4j
public final class SeatunnelKubernetesApplicationWorker {

    private SeatunnelKubernetesApplicationWorker() {}

    /**
     * Prepares worker configuration and creates its Engine member. Process termination uses the
     * member's shutdown hook; application-wide resource cleanup belongs to the master.
     *
     * @param args cluster name, master address and fixed slot count
     */
    public static void main(String[] args) {
        if (args.length != 3) {
            throw new IllegalArgumentException("Expected <cluster-name> <master-address> <slots>");
        }
        MemberConfiguration config = EngineYaml.load(EngineConfig.ClusterRole.WORKER);
        ApplicationConfiguration.configure(config, args[0], args[1], Integer.parseInt(args[2]));
        config.configureApplicationWorkerProcess();
        RunningSeaTunnelServer worker =
                ZetaMemberLauncher.start(config, null, new ResourceManagerDeployment());
        worker.getServer()
                .getClusterBackend()
                .onCoordinatorMemberRemoved(
                        address -> {
                            log.warn(
                                    "Application master {} left the cluster; shutting down worker",
                                    address);
                            // The master is already gone; waiting for a graceful worker drain
                            // cannot make progress.
                            Runtime.getRuntime().halt(1);
                        });
    }
}
