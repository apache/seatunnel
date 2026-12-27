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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.server.rest.HazelcastRestNodeContext;
import org.apache.seatunnel.engine.server.rest.RestNodeContext;

import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.stream.Collectors;

@Slf4j
public class UpdateTagsService extends BaseService {
    public UpdateTagsService(RestNodeContext nodeContext) {
        super(nodeContext);
    }

    /**
     * Creates the component on a Hazelcast member.
     *
     * @param nodeEngine node engine of the member
     */
    public UpdateTagsService(NodeEngineImpl nodeEngine) {
        this(HazelcastRestNodeContext.of(nodeEngine));
    }

    /**
     * Updates the local member tags from the request body.
     *
     * @param requestBody JSON request body containing the legacy flat tag map.
     * @return operation status JSON.
     */
    public ObjectNode updateTags(byte[] requestBody) {
        Map<String, Object> params = JsonUtils.toMap(requestHandle(requestBody));
        applyTags(params);
        ObjectNode result = JsonUtils.createObjectNode();
        result.put("status", "success");
        result.put("message", "update node tags done.");
        return result;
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
        applyTags(extractStructuredTagParams(params));
        return new JsonObject().add("status", "success").add("message", "update node tags done.");
    }

    private MemberImpl getLocalMember() {
        NodeEngineImpl nodeEngine = ((HazelcastRestNodeContext) nodeContext).nodeEngine();
        return (MemberImpl) nodeEngine.getLocalMember();
    }

    /**
     * Replaces the whole local tag set and logs an audit summary without any tag content: tag keys
     * and values are arbitrary operator input and may carry secrets, so their content must never
     * reach the server log.
     *
     * @param tagParams raw tag values from the request.
     */
    private void applyTags(Map<String, Object> tagParams) {
        Map<String, String> tags = toStringTags(tagParams);
        // Read before the change, because updateAttribute replaces the whole tag set: without this
        // copy the tags a job was scheduled against are gone with no record of what they were.
        int previousTagCount = nodeContext.localMemberTags().size();
        nodeContext.updateLocalTags(tags);
        log.info(
                "Node tags updated: node={}, previousTags={}, tags={}",
                nodeContext.localAddress(),
                summarizeTagCountForAudit(previousTagCount),
                summarizeTagsForAudit(tags));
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
