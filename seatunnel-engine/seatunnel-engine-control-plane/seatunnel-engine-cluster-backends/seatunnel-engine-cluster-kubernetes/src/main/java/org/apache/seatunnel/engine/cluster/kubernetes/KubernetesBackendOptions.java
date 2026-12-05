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

package org.apache.seatunnel.engine.cluster.kubernetes;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.engine.common.config.BackendOptions;
import org.apache.seatunnel.engine.common.config.EngineConfig;

import java.util.Map;
import java.util.Set;

/** Configuration discovery is side-effect free, including on installations outside Kubernetes. */
public final class KubernetesBackendOptions implements BackendOptions {
    static final String IDENTIFIER = "kubernetes";
    static final Option<String> NAMESPACE =
            Options.key("namespace")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Lease namespace. Defaults to the mounted ServiceAccount namespace, or default.");
    static final Option<String> LEASE_NAME =
            Options.key("lease-name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Lease name. Defaults to a stable name derived from the SeaTunnel cluster name.");
    static final Option<String> KUBECONFIG =
            Options.key("kubeconfig")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional kubeconfig file for a member running outside Kubernetes.");

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public String memberTransport() {
        return "hazelcast";
    }

    @Override
    public boolean supports(Role role) {
        return role == Role.CLUSTER;
    }

    @Override
    public void validate(EngineConfig config, Role role) {
        Set<String> keys = Set.of(NAMESPACE.key(), LEASE_NAME.key(), KUBECONFIG.key());
        for (Map.Entry<String, String> option : config.getClusterBackendOptions().entrySet()) {
            if (!keys.contains(option.getKey())
                    || option.getValue() == null
                    || option.getValue().isBlank()) {
                throw new IllegalArgumentException(
                        "Invalid seatunnel.engine.cluster.kubernetes option: " + option.getKey());
            }
        }
    }
}
