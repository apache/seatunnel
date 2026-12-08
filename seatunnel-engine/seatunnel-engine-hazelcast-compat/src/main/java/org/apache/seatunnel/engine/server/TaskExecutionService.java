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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.rpc.MemberRpcGateways;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.impl.NodeEngineImpl;

/** Worker service exposed to embedded 3.1 clients by the Hazelcast member. */
public class TaskExecutionService extends WorkerTaskExecutor {
    private final NodeEngineImpl nodeEngine;
    private final SeaTunnelConfig config;

    public TaskExecutionService(
            ClassLoaderService loaders,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engine,
            EventService events) {
        this(
                loaders,
                nodeEngine,
                engine,
                events,
                ConfigProvider.locateAndGetSeaTunnelConfig(),
                bindings(nodeEngine, engine));
    }

    TaskExecutionService(
            ClassLoaderService loaders,
            NodeEngineImpl nodeEngine,
            SeaTunnelEngineContext engine,
            EventService events,
            SeaTunnelConfig config,
            MemberRpcGateways bindings) {
        super(loaders, engine, events, config, bindings);
        this.nodeEngine = nodeEngine;
        this.config = config;
    }

    private static MemberRpcGateways bindings(
            NodeEngineImpl nodeEngine, SeaTunnelEngineContext engine) {
        SeaTunnelServer member = nodeEngine.getService(EngineMember.SERVICE_NAME);
        if (member != null) {
            if (member.getMemberGateways() != null) {
                return member.getMemberGateways();
            }
            if (!member.getSeaTunnelConfig().getEngineConfig().usesNativeMemberServices()) {
                throw new IllegalStateException("Independent member RPC services are unavailable");
            }
        }
        if (engine.getMemberBindings() instanceof HazelcastMemberBindings) {
            return (HazelcastMemberBindings) engine.getMemberBindings();
        }
        throw new IllegalStateException("Hazelcast member RPC services are unavailable");
    }

    public NodeEngineImpl getNodeEngine() {
        return nodeEngine;
    }

    public SeaTunnelConfig getSeaTunnelConfig() {
        return config;
    }

    public TaskDeployState deployTask(Data payload) {
        return deployTask(payload.toByteArray(), legacyDeploymentCodec());
    }

    public TaskDeployState deployTask(TaskGroupImmutableInformation descriptor) {
        return deployTask(descriptor.deployment(), legacyDeploymentCodec());
    }

    private HazelcastDeploymentPayloadCodec legacyDeploymentCodec() {
        return new HazelcastDeploymentPayloadCodec(nodeEngine.getSerializationService());
    }
}
