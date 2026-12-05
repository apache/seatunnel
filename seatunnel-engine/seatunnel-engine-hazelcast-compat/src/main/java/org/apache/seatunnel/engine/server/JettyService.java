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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.shade.org.eclipse.jetty.server.Server;

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.server.rest.service.hazelcast.HazelcastRestServices;

import com.hazelcast.spi.impl.NodeEngineImpl;

/** Retains the Jetty bootstrap methods exposed by the 3.1.0 engine server. */
@Deprecated
public class JettyService extends JettyHttpServer {
    private final NodeEngineImpl nodeEngine;

    public JettyService(NodeEngineImpl nodeEngine, SeaTunnelConfig seaTunnelConfig) {
        super(seaTunnelConfig.getEngineConfig().getHttpConfig());
        this.nodeEngine = nodeEngine;
    }

    public void enableHttps(Server server, SeaTunnelConfig seaTunnelConfig) {
        configureHttps(server, seaTunnelConfig.getEngineConfig().getHttpConfig());
    }

    public void createJettyServer() {
        SeaTunnelServer localServer = HazelcastRestServices.findServer(nodeEngine, false);
        createJettyServer(HazelcastRestServices.create(nodeEngine, localServer));
    }
}
