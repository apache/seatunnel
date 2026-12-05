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
import org.apache.seatunnel.engine.common.runtime.DeployType;
import org.apache.seatunnel.engine.rpc.ResourceManagerGateway;

import com.hazelcast.spi.impl.NodeEngine;

import java.util.Objects;

/** Creates the standalone or application resource manager owned by one Engine coordinator. */
public class ResourceManagerFactory extends ResourceManagerDeployment {
    /**
     * Adapts deployment settings while preserving custom factories supplied by 3.1 integrations.
     */
    public static ResourceManagerFactory forDeployment(ResourceManagerDeployment deployment) {
        if (deployment instanceof ResourceManagerFactory) {
            return (ResourceManagerFactory) deployment;
        }
        return new ResourceManagerFactory(
                deployment.getDeployType(),
                deployment.getApplicationId(),
                deployment.getSpecification(),
                deployment.getDriver());
    }

    /** Creates a factory for the default standalone deployment. */
    public ResourceManagerFactory() {
        this(DeployType.STANDALONE, null, null, null);
    }

    /**
     * Receives application dependencies prepared by the platform entrypoint.
     *
     * <p>The factory is passed through member creation before a NodeEngine exists. It neither
     * discovers platform SDKs nor initializes the driver. The caller owns the driver until the
     * created manager is initialized.
     */
    public ResourceManagerFactory(
            DeployType deployType,
            String applicationId,
            ApplicationSpecification specification,
            ResourceManagerDriver<?> driver) {
        super(deployType, applicationId, specification, driver);
    }

    /** Creates an uninitialized manager once its node is available; the coordinator owns it. */
    public ResourceManager createResourceManager(NodeEngine nodeEngine, EngineConfig engineConfig) {
        return createResourceManager(
                nodeEngine, engineConfig, HazelcastResourceManagerGateway.forNode(nodeEngine));
    }

    /**
     * Creates an uninitialized manager bound to the coordinator's worker gateway.
     *
     * @param engineConfig configuration selecting scheduling policy and execution mode
     * @param gateway membership observations and worker calls for this coordinator
     * @return a manager owned by the coordinator and initialized by its caller
     * @throws IllegalStateException if application deployment dependencies were not supplied
     */
    public ResourceManager createResourceManager(
            EngineConfig engineConfig, ResourceManagerGateway gateway) {
        return createResourceManager(null, engineConfig, gateway);
    }

    private ResourceManager createResourceManager(
            NodeEngine nodeEngine, EngineConfig engineConfig, ResourceManagerGateway gateway) {
        Objects.requireNonNull(gateway, "gateway");
        DeployType deployType = getDeployType();
        String applicationId = getApplicationId();
        ApplicationSpecification specification = getSpecification();
        ResourceManagerDriver<?> driver = getDriver();
        if (DeployType.STANDALONE.equals(deployType)) {
            return new StandaloneResourceManager(nodeEngine, engineConfig, gateway);
        }
        if (DeployType.KUBERNETES.equals(deployType)) {
            if (applicationId == null || specification == null || driver == null) {
                throw new IllegalStateException(
                        "Application deployment requires an application ID, specification and driver");
            }
            return new ApplicationResourceManager<>(
                    nodeEngine, engineConfig, gateway, applicationId, specification, driver);
        }
        throw new UnsupportedDeployTypeException(deployType);
    }
}
