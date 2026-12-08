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
import org.apache.seatunnel.engine.server.utils.RestUtil;

import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Collectors;

public class UpdateTagsService {
    private final Consumer<Map<String, String>> updateLocalTags;

    public UpdateTagsService(Consumer<Map<String, String>> updateLocalTags) {
        this.updateLocalTags = updateLocalTags;
    }

    public ObjectNode updateTags(byte[] requestBody) {
        Map<String, Object> params = JsonUtils.toMap(RestUtil.parseRequestBody(requestBody));
        Map<String, String> tags =
                params.entrySet().stream()
                        .collect(
                                Collectors.toMap(
                                        Map.Entry::getKey,
                                        value ->
                                                value.getValue() != null
                                                        ? value.getValue().toString()
                                                        : ""));
        updateLocalTags.accept(tags);
        ObjectNode result = JsonUtils.createObjectNode();
        result.put("status", "success");
        result.put("message", "update node tags done.");
        return result;
    }
}
