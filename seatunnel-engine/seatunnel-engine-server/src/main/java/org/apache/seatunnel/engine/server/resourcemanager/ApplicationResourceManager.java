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

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceIDRetrievable;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.Objects;

/**
 * Coordinates external worker processes with Engine worker registration for one application.
 *
 * <p>The platform driver owns pods or containers; this resource manager owns the complete driver
 * lifecycle and is also the coordinator's normal slot registry. A worker becomes ready only after
 * it has registered through the Engine heartbeat path inherited from {@link
 * AbstractResourceManager}. The worker provisioning lifecycle itself lives in {@link WorkerGroup},
 * which dedicated-worker scheduling can reuse for a single job.
 */
@Slf4j
public class ApplicationResourceManager<WorkerType extends ResourceIDRetrievable>
        extends AbstractResourceManager {

    private static final String ABORT_DIAGNOSTICS =
            "Application master stopped before job completion";

    @Getter private final String applicationId;
    private final WorkerGroup<WorkerType> workers;

    protected ApplicationResourceManager(
            NodeEngine nodeEngine,
            EngineConfig engineConfig,
            String applicationId,
            ApplicationSpecification specification,
            ResourceManagerDriver<WorkerType> driver) {
        super(nodeEngine, engineConfig);
        this.applicationId = Objects.requireNonNull(applicationId, "applicationId");
        Objects.requireNonNull(specification, "specification");
        Objects.requireNonNull(driver, "driver");
        this.workers =
                new WorkerGroup<>(
                        "Application",
                        driver,
                        specification.getWorkerCount(),
                        specification.getWorkerSpecification(),
                        specification.getStartupTimeoutMillis(),
                        this::getMasterAddress,
                        () -> workerCount(Collections.emptyMap()));
    }

    /** Initializes this application's worker lifecycle; called once by the coordinator. */
    @Override
    public synchronized void init() {
        log.info("Init application ResourceManager");
        try {
            super.init();
            applyWorker();
        } catch (Exception e) {
            IllegalStateException initializationFailure =
                    new IllegalStateException(
                            "Could not initialize application resource manager", e);
            try {
                close();
            } catch (RuntimeException cleanupFailure) {
                initializationFailure.addSuppressed(cleanupFailure);
            }
            throw initializationFailure;
        }
    }

    /** Starts driver initialization and worker registration without blocking the master thread. */
    public void applyWorker() {
        workers.start();
    }

    /** Waits for resources within the startup timeout, including driver initialization. */
    public void awaitWorkerRegistration() throws Exception {
        workers.awaitWorkerRegistration();
    }

    /** Stops allocation and releases all platform workers before the Engine master is stopped. */
    public void stopApplicationWorkers() throws Exception {
        workers.stop();
    }

    /** Publishes the final application result after job and worker cleanup. */
    public void finish(ApplicationStatus status, String diagnostics) throws Exception {
        workers.finish(status, diagnostics);
    }

    /** Notifies the job owner of the first asynchronous allocation or worker failure. */
    public CompletableFuture<Void> getFailureFuture() {
        return workers.getFailureFuture();
    }

    /** Stops application workers and closes the platform driver. */
    @Override
    protected void closeResourceManager() throws Exception {
        workers.close(ABORT_DIAGNOSTICS);
    }

    private String getMasterAddress() {
        Address masterAddress = nodeEngine.getThisAddress();
        String host = masterAddress.getHost();
        return (host.contains(":") ? "[" + host + "]" : host) + ":" + masterAddress.getPort();
    }
}
