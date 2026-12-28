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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.List;

/**
 * Control surface of the resident worker on one host.
 *
 * <p>The driver depends on this interface rather than on a transport: the implementation that
 * serves it over gRPC and the local implementation used by tests behave the same. Launch is
 * synchronous from the caller's point of view; completion means the process started, not that it
 * registered with the engine.
 */
@Experimental
public interface WorkerAgent {

    /**
     * Starts one child worker on this host.
     *
     * @param request worker identity and numeric requirements
     * @throws RuntimeException when the process cannot be started or the host launch limit is
     *     reached
     */
    void launch(WorkerLaunchRequest request);

    /**
     * Stops one child worker.
     *
     * @param resourceId worker identity; terminating an unknown worker is harmless
     */
    void terminate(String resourceId);

    /**
     * @return every child process this host knows, including ones adopted after an agent restart
     */
    List<WorkerProcessInfo> processes();
}
