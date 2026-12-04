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

    /**
     * Updates the local member tags from the request body.
     *
     * @param requestBody JSON request body containing the legacy flat tag map.
     * @return operation status JSON.
     */
    public JsonObject updateTags(byte[] requestBody) {
        return updateTags(JsonUtils.toMap(requestHandle(requestBody)), getLocalMember());
    }

    /**
     * Updates tags through the structured, target-validated Web UI request format.
     *
     * @param requestBody JSON request body containing {@code uuid} and a nested {@code tags}
     *     object.
     * @return operation status JSON.
     */
    public JsonObject updateLocalMemberTags(byte[] requestBody) {
        Map<String, Object> params = JsonUtils.toMap(requestHandle(requestBody));
        MemberImpl localMember = getLocalMember();
        validateTargetMember(params, localMember);
        return updateTags(extractStructuredTagParams(params), localMember);
    }

    private MemberImpl getLocalMember() {
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
        NodeEngineImpl nodeEngine = seaTunnelServer.getNodeEngine();
        return nodeEngine.getLocalMember();
    }

    private JsonObject updateTags(Map<String, Object> tagParams, MemberImpl localMember) {
        // A copy, because the worker name may be added to the requested tags below.
        Map<String, String> tags = new HashMap<>(toStringTags(tagParams));
        // updateAttribute replaces the whole tag set, so the previous size is read first. Only
        // counts are logged on purpose: tag keys and values are arbitrary operator input and may
        // carry secrets, so their content must never reach the server log.
        int previousTagCount = localMember.getAttributes().size();
        EngineConfig engineConfig =
                getSeaTunnelServer(false).getSeaTunnelConfig().getEngineConfig();
        // The worker name identifies this node in worker groups and is not a tag, but it is
        // carried in the same attribute set. On a node that takes part in worker groups, because
        // it has a `worker-name` or has worker groups enabled, the name must survive the
        // replacement and cannot be set from here. On every other node the key is an ordinary
        // tag, as it was before worker groups existed. Both request formats come through here.
        if (engineConfig.getWorkerName() != null
                || engineConfig.getWorkerGroupConfig().isEnabled()) {
            String workerName = localMember.getAttribute(Constant.WORKER_NAME_ATTRIBUTE);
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
                "Node tags updated: node={}, previousTags={}, tags={}",
                localMember.getAddress(),
                summarizeTagCountForAudit(previousTagCount),
                summarizeTagsForAudit(tags));
        return new JsonObject().add("status", "success").add("message", "update node tags done.");
    }

    /**
     * Validates that the target uuid matches the local member.
     *
     * @param params parsed request parameters.
     * @param localMember member served by the current REST endpoint.
     */
    private void validateTargetMember(Map<String, Object> params, MemberImpl localMember) {
        Object uuid = params.get("uuid");
        if (uuid == null || !localMember.getUuid().toString().equals(uuid.toString())) {
            throw new IllegalArgumentException(
                    "Target member uuid must match the REST node serving this request.");
        }
    }

    /**
     * Extracts tags from the structured request format.
     *
     * @param params parsed request parameters.
     * @return tag map from the structured request, with string values only.
     * @throws IllegalArgumentException if tags is not an object or contains a non-string value.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> extractStructuredTagParams(Map<String, Object> params) {
        Object tags = params.get("tags");
        if (!(tags instanceof Map)) {
            throw new IllegalArgumentException("The tags field must be an object.");
        }
        Map<String, Object> tagParams = (Map<String, Object>) tags;
        for (Object value : tagParams.values()) {
            if (!(value instanceof String)) {
                throw new IllegalArgumentException("Tag values must be strings.");
            }
        }
        return tagParams;
    }

    /**
     * Converts JSON values to Hazelcast member attribute strings.
     *
     * @param tagParams raw tag values from the request.
     * @return string tags accepted by Hazelcast member attributes.
     */
    static Map<String, String> toStringTags(Map<String, Object> tagParams) {
        return tagParams.entrySet().stream()
                .collect(
                        Collectors.toMap(
                                Map.Entry::getKey,
                                value ->
                                        value.getValue() != null
                                                ? value.getValue().toString()
                                                : ""));
    }

    /**
     * Produces a content-free audit summary for a user-supplied tag map.
     *
     * <p>Tags are arbitrary user input, so neither their keys nor values are safe to write to the
     * server log.
     *
     * @param tags updated tag map.
     * @return the number of tags without any tag content.
     */
    static String summarizeTagsForAudit(Map<String, String> tags) {
        return summarizeTagCountForAudit(tags.size());
    }

    private static String summarizeTagCountForAudit(int tagCount) {
        return tagCount + " tag(s)";
    }
}
