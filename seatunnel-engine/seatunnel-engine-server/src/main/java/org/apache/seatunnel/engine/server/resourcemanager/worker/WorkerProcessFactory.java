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

package org.apache.seatunnel.engine.server.resourcemanager.worker;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions.WorkerServerConfigOptions;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.runtime.WorkerExecutionMode;
import org.apache.seatunnel.engine.common.utils.FactoryUtil;
import org.apache.seatunnel.engine.server.SeaTunnelServer;

import java.util.function.Supplier;

/** Creates the parent member for a worker execution mode supplied by a separate module. */
public interface WorkerProcessFactory {

    /** @return the worker execution mode name used by {@link FactoryUtil} */
    String factoryIdentifier();

    /** Creates a fresh server whose lifecycle is owned by the Hazelcast node extension. */
    SeaTunnelServer createServer(SeaTunnelConfig config);

    /**
     * Chooses the server constructor before starting Hazelcast. Embedded clients and master-only
     * nodes never load worker plugins. The built-in worker also works without provider jars.
     *
     * @param config resolved settings for a member started without an explicit platform factory
     * @return constructor invoked once per node extension
     */
    static Supplier<SeaTunnelServer> resolve(SeaTunnelConfig config) {
        EngineConfig engine = config.getEngineConfig();
        WorkerExecutionMode mode = engine.getWorkerResourceManager();
        if (!engine.getClusterRole().hasWorker()
                || engine.getMode() == ExecutionMode.LOCAL
                || mode == WorkerExecutionMode.STANDALONE) {
            return () -> new SeaTunnelServer(config);
        }
        try {
            WorkerProcessFactory factory =
                    FactoryUtil.discoverFactory(
                            Thread.currentThread().getContextClassLoader(),
                            WorkerProcessFactory.class,
                            mode.name());
            return () -> factory.createServer(config);
        } catch (SeaTunnelEngineException failure) {
            throw new IllegalArgumentException(
                    "Cannot resolve "
                            + WorkerServerConfigOptions.WORKER_RESOURCE_MANAGER.key()
                            + "="
                            + mode
                            + " on the worker classpath",
                    failure);
        }
    }
}
