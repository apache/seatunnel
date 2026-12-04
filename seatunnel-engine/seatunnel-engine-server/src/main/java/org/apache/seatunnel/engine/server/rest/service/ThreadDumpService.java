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

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Map;

public class ThreadDumpService extends BaseService {
    public ThreadDumpService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    public ArrayNode getThreadDump() {

        Map<Thread, StackTraceElement[]> threadStacks = Thread.getAllStackTraces();
        ArrayNode threadInfoList = JsonUtils.createArrayNode();
        for (Map.Entry<Thread, StackTraceElement[]> entry : threadStacks.entrySet()) {
            StringBuilder stackTraceBuilder = new StringBuilder();
            for (StackTraceElement element : entry.getValue()) {
                stackTraceBuilder.append(element.toString()).append("\n");
            }
            String stackTrace = stackTraceBuilder.toString().trim();
            ObjectNode threadInfo = JsonUtils.createObjectNode();
            threadInfo.put("threadName", entry.getKey().getName());
            threadInfo.put("threadId", entry.getKey().getId());
            threadInfo.put("threadState", entry.getKey().getState().name());
            threadInfo.put("stackTrace", stackTrace);
            threadInfoList.add(threadInfo);
        }

        return threadInfoList;
    }
}
