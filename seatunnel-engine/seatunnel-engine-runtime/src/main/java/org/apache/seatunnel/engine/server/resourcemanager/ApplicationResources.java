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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

/**
 * Lifecycle of the external workers allocated to one application. The job runner waits for engine
 * registration before submitting the job and waits for platform cleanup before publishing its final
 * status. The coordinator also uses these workers through its ordinary slot scheduler.
 */
public interface ApplicationResources extends AutoCloseable {
    /** Shuts down the resource manager and releases the driver. */
    @Override
    void close();
    /** Returns the platform application identifier. */
    String getApplicationId();
    /**
     * Returns the driver-owned failure signal used alongside the job's execution future. The caller
     * observes the signal without completing or cancelling it.
     */
    CompletableFuture<Void> getFailureFuture();
    /**
     * Waits for platform allocation and engine registration through the configured startup
     * deadline.
     */
    void awaitWorkerRegistration() throws Exception;
    /** Releases allocated processes and awaits outstanding platform cleanup. */
    void stopApplicationWorkers() throws Exception;
    /**
     * Publishes the terminal application result to the external platform.
     *
     * @param status final outcome, including failures during worker cleanup
     * @param diagnostics optional explanation for the platform's application report
     * @throws Exception if the platform cannot record the result
     */
    void finish(ApplicationStatus status, String diagnostics) throws Exception;
}
