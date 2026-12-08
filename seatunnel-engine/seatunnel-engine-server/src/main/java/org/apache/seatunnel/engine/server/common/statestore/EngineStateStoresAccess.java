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

package org.apache.seatunnel.engine.server.common.statestore;

import org.apache.seatunnel.engine.server.NodeExtension;
import org.apache.seatunnel.engine.server.SeaTunnelServer;

import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.NodeEngineImpl;

/**
 * Resolves the engine state stores from a running node.
 *
 * <p>Components that only have a {@link NodeEngine} — task threads and worker-side services, for
 * example — need the stores the node's server was bootstrapped with. Going through the node
 * extension keeps a single bundle per node instead of constructing another one.
 */
public final class EngineStateStoresAccess {
    private EngineStateStoresAccess() {}

    /**
     * Returns the state stores of the engine running on the given node.
     *
     * @param nodeEngine node engine of the current process
     * @return the node's state stores
     * @throws IllegalStateException when the node does not run the SeaTunnel engine extension
     */
    public static EngineStateStores fromNodeEngine(NodeEngine nodeEngine) {
        if (!(nodeEngine instanceof NodeEngineImpl)) {
            throw new IllegalStateException(
                    "The state stores require the Hazelcast node engine: "
                            + nodeEngine.getClass().getName());
        }
        com.hazelcast.instance.impl.NodeExtension extension =
                ((NodeEngineImpl) nodeEngine).getNode().getNodeExtension();
        if (!(extension instanceof NodeExtension)) {
            throw new IllegalStateException(
                    "The node does not run the SeaTunnel engine extension: "
                            + extension.getClass().getName());
        }
        SeaTunnelServer server = ((NodeExtension) extension).getSeaTunnelServer();
        if (server == null) {
            throw new IllegalStateException("The SeaTunnel engine server is not initialized yet");
        }
        return server.getEngineContext().getStateStores();
    }
}
