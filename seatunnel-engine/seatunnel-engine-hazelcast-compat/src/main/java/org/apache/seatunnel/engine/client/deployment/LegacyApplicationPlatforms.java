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

package org.apache.seatunnel.engine.client.deployment;

import org.apache.seatunnel.engine.client.EngineClient;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;
import org.apache.seatunnel.engine.common.runtime.DeployType;

import java.util.ServiceLoader;
import java.util.function.Supplier;

/** Connects the 3.1 deployment SPI to the current application and client contracts. */
public final class LegacyApplicationPlatforms implements ApplicationPlatformLoader.Compatibility {
    @Override
    public ApplicationPlatformFactory<?> find(DeployType type) {
        return ApplicationPlatformLoader.find(
                type, ServiceLoader.load(ApplicationClusterDescriptorFactory.class));
    }

    /** Supplies the return type encoded in previously compiled Java clients. */
    public static <I> ClusterDescriptor<I> descriptor(ApplicationPlatform<I> platform) {
        return new ClusterDescriptor<I>() {
            @Override
            public I deployApplication(ApplicationSpecification specification) throws Exception {
                return platform.deployApplication(specification);
            }

            @Override
            public SeatunnelClientProvider retrieve(I id) throws Exception {
                Supplier<? extends EngineClient> factory = platform.retrieve(id);
                return () -> {
                    EngineClient client = factory.get();
                    if (client instanceof SeaTunnelClient) {
                        return (SeaTunnelClient) client;
                    }
                    client.close();
                    throw new IllegalStateException(
                            "The selected client does not implement the 3.1 SDK facade");
                };
            }

            @Override
            public ApplicationStatus getApplicationStatus(I id) throws Exception {
                return platform.getApplicationStatus(id);
            }

            @Override
            public void cancelApplication(I id) throws Exception {
                platform.cancelApplication(id);
            }

            @Override
            public void close() throws Exception {
                platform.close();
            }
        };
    }
}
