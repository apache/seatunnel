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

package org.apache.seatunnel.core.starter.seatunnel.command;

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.seatunnel.shade.org.apache.commons.lang3.JavaVersion;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;
import org.apache.seatunnel.shade.org.apache.commons.lang3.SystemUtils;

import org.apache.seatunnel.core.starter.command.Command;
import org.apache.seatunnel.core.starter.seatunnel.args.ServerCommandArgs;
import org.apache.seatunnel.engine.client.EngineClientProvider;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.EngineYaml;
import org.apache.seatunnel.engine.common.config.MemberConfiguration;
import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.server.ZetaMemberLauncher;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManagerDeployment;

import lombok.extern.slf4j.Slf4j;

import java.util.Locale;
import java.util.Set;

/** This command is used to execute the SeaTunnel engine job by SeaTunnel API. */
@Slf4j
public class ServerExecuteCommand implements Command<ServerCommandArgs> {

    private final ServerCommandArgs serverCommandArgs;

    public ServerExecuteCommand(ServerCommandArgs serverCommandArgs) {
        this.serverCommandArgs = serverCommandArgs;
    }

    @Override
    public void execute() {
        checkEnvironment();
        String role = serverCommandArgs.getClusterRole();
        EngineConfig.ClusterRole selected = role(role);
        if (serverCommandArgs.isShowClusterMembers()) {
            EngineClientProvider.select(EngineYaml.clusterBackend())
                    .printClusterMembers(serverCommandArgs.getClusterName());
            return;
        }
        MemberConfiguration seaTunnelConfig = EngineYaml.load(selected);
        configureRole(seaTunnelConfig, selected);

        ZetaMemberLauncher.start(
                seaTunnelConfig, Thread.currentThread().getName(), new ResourceManagerDeployment());
    }

    /** Returns the selected provider's member snapshot for callers of the 3.1 CLI API. */
    @SuppressWarnings("rawtypes")
    public Set showClusterMembers() {
        EngineClientProvider provider = EngineClientProvider.select(EngineYaml.clusterBackend());
        if (provider instanceof EngineClientProvider.ReleasedMembership) {
            return ((EngineClientProvider.ReleasedMembership) provider)
                    .showClusterMembers(serverCommandArgs.getClusterName());
        }
        throw new UnsupportedOperationException(
                "The 3.1 membership snapshot is unavailable for " + provider.identifier());
    }

    private static EngineConfig.ClusterRole role(String value) {
        if (StringUtils.isBlank(value)) {
            return EngineConfig.ClusterRole.MASTER_AND_WORKER;
        }
        try {
            return EngineConfig.ClusterRole.valueOf(value.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException failure) {
            throw new EngineOperationException("Not supported cluster role: " + value, failure);
        }
    }

    /**
     * Applies the cluster role to the SeaTunnel config based on the provided role string. Supports
     * master, worker and master_and_worker (case-insensitive).
     *
     * @param configuration the SeaTunnel config to configure
     * @param clusterRole the cluster role string
     */
    @VisibleForTesting
    static void applyClusterRole(MemberConfiguration configuration, String clusterRole) {
        configureRole(configuration, role(clusterRole));
    }

    private static void configureRole(
            MemberConfiguration configuration, EngineConfig.ClusterRole selected) {
        if (selected == EngineConfig.ClusterRole.WORKER) {
            configuration.configureWorkerRole();
        } else {
            configuration.getEngineConfig().setClusterRole(selected);
        }
    }

    private void checkEnvironment() {
        if (isUnsupportedJavaVersion()) {
            log.warn(
                    "The current JDK version is not supported. "
                            + "Please use JDK 11 or JDK 17 to run SeaTunnel.");
        }
    }

    static boolean isUnsupportedJavaVersion() {
        return !SystemUtils.isJavaVersionAtLeast(JavaVersion.JAVA_11);
    }
}
