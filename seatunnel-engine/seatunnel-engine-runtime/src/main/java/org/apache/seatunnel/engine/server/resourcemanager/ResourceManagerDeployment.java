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

import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.runtime.DeployType;

/** Carries worker deployment settings from the platform entry point to a member during startup. */
public class ResourceManagerDeployment {
    private final DeployType deployType;
    private final String applicationId;
    private final ApplicationSpecification specification;
    private final ResourceManagerDriver<?> driver;

    /** Uses existing cluster workers in standalone mode. */
    public ResourceManagerDeployment() {
        this(DeployType.STANDALONE, null, null, null);
    }

    /**
     * Receives application dependencies prepared by the platform entrypoint.
     *
     * <p>The entry point supplies this configuration before the local member starts. It neither
     * discovers platform SDKs nor initializes the driver. The caller owns the driver until the
     * created manager is initialized.
     */
    public ResourceManagerDeployment(
            DeployType deployType,
            String applicationId,
            ApplicationSpecification specification,
            ResourceManagerDriver<?> driver) {
        this.deployType = deployType;
        this.applicationId = applicationId;
        this.specification = specification;
        this.driver = driver;
    }

    /** Identifies the platform responsible for starting external workers. */
    public DeployType getDeployType() {
        return deployType;
    }

    /** Returns the application ID supplied by the entry point, or null in standalone mode. */
    public String getApplicationId() {
        return applicationId;
    }

    /** Returns resource requirements supplied by the entry point, or null in standalone mode. */
    public ApplicationSpecification getSpecification() {
        return specification;
    }

    /** Returns the platform's worker driver, or null in standalone mode. */
    public ResourceManagerDriver<?> getDriver() {
        return driver;
    }
}
