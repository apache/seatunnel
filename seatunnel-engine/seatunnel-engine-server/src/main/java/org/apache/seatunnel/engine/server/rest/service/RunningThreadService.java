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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.server.rest.HazelcastRestNodeContext;
import org.apache.seatunnel.engine.server.rest.RestNodeContext;

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Comparator;

public class RunningThreadService extends BaseService {
    public RunningThreadService(RestNodeContext nodeContext) {
        super(nodeContext);
    }

    /**
     * Creates the component on a Hazelcast member.
     *
     * @param nodeEngine node engine of the member
     */
    public RunningThreadService(NodeEngineImpl nodeEngine) {
        this(HazelcastRestNodeContext.of(nodeEngine));
    }

    public ArrayNode getRunningThread() {
        return Thread.getAllStackTraces().keySet().stream()
                .sorted(Comparator.comparing(Thread::getName))
                .map(
                        stackTraceElements -> {
                            ObjectNode jobInfoJson = JsonUtils.createObjectNode();
                            jobInfoJson.put("threadName", stackTraceElements.getName());
                            jobInfoJson.put(
                                    "classLoader",
                                    String.valueOf(stackTraceElements.getContextClassLoader()));
                            return jobInfoJson;
                        })
                .collect(JsonUtils::createArrayNode, ArrayNode::add, ArrayNode::addAll);
    }
}
