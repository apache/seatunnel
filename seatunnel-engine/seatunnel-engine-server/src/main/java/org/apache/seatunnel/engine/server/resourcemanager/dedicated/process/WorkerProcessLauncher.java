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

import java.io.IOException;
import java.nio.file.Path;

/**
 * Starts a child worker process.
 *
 * <p>It is a separate interface so the agent's bookkeeping (launch limit, log isolation, pid state
 * file, adoption after restart) can be tested without starting real JVMs.
 */
@Experimental
public interface WorkerProcessLauncher {

    /**
     * Starts one worker.
     *
     * @param request worker identity and numeric requirements
     * @param stdoutFile file that receives standard output
     * @param stderrFile file that receives standard error
     * @return handle to the started process
     * @throws IOException when the process cannot be started
     */
    LaunchedWorkerProcess launch(WorkerLaunchRequest request, Path stdoutFile, Path stderrFile)
            throws IOException;
}
