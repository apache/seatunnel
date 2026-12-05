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
import org.apache.seatunnel.engine.rpc.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceIDRetrievable;

import com.hazelcast.spi.impl.NodeEngine;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.concurrent.ExecutionException;

/**
 * Coordinates external worker processes with Engine worker registration for one application.
 *
 * <p>The platform driver owns pods or containers; this resource manager owns the complete driver
 * lifecycle and is also the coordinator's normal slot registry. A worker becomes ready only after
 * it has registered through the Engine heartbeat path inherited from {@link
 * AbstractResourceManager}.
 */
@Slf4j
public class ApplicationResourceManager<WorkerType extends ResourceIDRetrievable>
        extends AbstractResourceManager
        implements ResourceEventHandler<WorkerType>, ApplicationResources {

    private final ApplicationWorkerLifecycle<WorkerType> applicationWorkers;

    protected ApplicationResourceManager(
            NodeEngine nodeEngine,
            EngineConfig engineConfig,
            String applicationId,
            ApplicationSpecification specification,
            ResourceManagerDriver<WorkerType> driver) {
        this(
                nodeEngine,
                engineConfig,
                HazelcastResourceManagerGateway.forNode(nodeEngine),
                applicationId,
                specification,
                driver);
    }

    ApplicationResourceManager(
            NodeEngine nodeEngine,
            EngineConfig engineConfig,
            ResourceManagerGateway gateway,
            String applicationId,
            ApplicationSpecification specification,
            ResourceManagerDriver<WorkerType> driver) {
        super(nodeEngine, engineConfig, gateway);
        this.applicationWorkers =
                new ApplicationWorkerLifecycle<>(
                        this,
                        () -> workerCount(Collections.emptyMap()),
                        () -> this.gateway.localEndpoint().toString(),
                        applicationId,
                        specification,
                        driver);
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

    public void applyWorker() {
        applicationWorkers.applyWorker();
    }

    public String getApplicationId() {
        return applicationWorkers.getApplicationId();
    }

    public CompletableFuture<Void> getFailureFuture() {
        return applicationWorkers.getFailureFuture();
    }

    public void awaitWorkerRegistration() throws Exception {
        applicationWorkers.awaitWorkerRegistration();
    }

    public void checkFailure() throws ExecutionException {
        applicationWorkers.checkFailure();
    }

    public void stopApplicationWorkers() throws Exception {
        applicationWorkers.stopApplicationWorkers();
    }

    public void finish(ApplicationStatus status, String diagnostics) throws Exception {
        applicationWorkers.finish(status, diagnostics);
    }

    @Override
    protected void closeResourceManager() throws Exception {
        applicationWorkers.close();
    }

    @Override
    public void onError(Throwable error) {
        applicationWorkers.onError(error);
    }

    @Override
    public void onWorkerTerminated(WorkerType worker, String diagnostics) {
        applicationWorkers.onWorkerTerminated(worker, diagnostics);
    }
}
