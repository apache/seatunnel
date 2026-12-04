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

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.SeaTunnelServer;

import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

@Slf4j
public class UpdateTagsService extends BaseService {
    public UpdateTagsService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    public JsonObject updateTags(byte[] requestBody) {
        Map<String, Object> params = JsonUtils.toMap(requestHandle(requestBody));
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);

        NodeEngineImpl nodeEngine = seaTunnelServer.getNodeEngine();
        MemberImpl localMember = nodeEngine.getLocalMember();

        Map<String, String> tags =
                params.entrySet().stream()
                        .collect(
                                Collectors.toMap(
                                        Map.Entry::getKey,
                                        value ->
                                                value.getValue() != null
                                                        ? value.getValue().toString()
                                                        : ""));
        // Read before the change, because updateAttribute replaces the whole tag set: without this
        // copy the tags a job was scheduled against are gone with no record of what they were.
        Map<String, String> previousTags = new HashMap<>(localMember.getAttributes());
        EngineConfig engineConfig = seaTunnelServer.getSeaTunnelConfig().getEngineConfig();
        // The worker name identifies this node in worker groups and is not a tag, but it is
        // carried in the same attribute set. On a node that takes part in worker groups, because
        // it has a `worker-name` or has worker groups enabled, the name must survive the
        // replacement and cannot be set from here. On every other node the key is an ordinary
        // tag, as it was before worker groups existed.
        if (engineConfig.getWorkerName() != null
                || engineConfig.getWorkerGroupConfig().isEnabled()) {
            String workerName = previousTags.get(Constant.WORKER_NAME_ATTRIBUTE);
            if (tags.containsKey(Constant.WORKER_NAME_ATTRIBUTE)
                    && !tags.get(Constant.WORKER_NAME_ATTRIBUTE).equals(workerName)) {
                throw new IllegalArgumentException(
                        String.format(
                                "The tag '%s' is reserved for the worker name and can only be set "
                                        + "with `worker-name` in seatunnel.yaml.",
                                Constant.WORKER_NAME_ATTRIBUTE));
            }
            if (workerName != null) {
                tags.put(Constant.WORKER_NAME_ATTRIBUTE, workerName);
            }
        }
        localMember.updateAttribute(tags);
        log.info(
                "Node tags updated: node={}, {} -> {}",
                localMember.getAddress(),
                previousTags,
                tags);
        return new JsonObject().add("status", "success").add("message", "update node tags done.");
    }
}
