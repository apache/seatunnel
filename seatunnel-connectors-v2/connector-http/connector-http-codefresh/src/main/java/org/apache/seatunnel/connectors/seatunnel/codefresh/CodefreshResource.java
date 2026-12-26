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
package org.apache.seatunnel.connectors.seatunnel.codefresh;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

/**
 * Codefresh read operations in deterministic scan order.
 *
 * <p>Each operation defines its own identity and payload extraction rules.
 */
enum CodefreshResource {
    ACCOUNTS("accounts", null, "_id", null),
    ACCOUNT_SETTINGS("account_settings", "account-settings", "_id", "updatedAt"),
    AGENTS("agents", "agents", "id", null),
    BUILDS("builds", "workflow", "id", "created"),
    AUDIT("audit", "audit", "id", "createdAt"),
    ANALYTICS_METADATA("analytics_metadata", "analytics/metadata", "reportName", null),
    ANALYTICS_REPORTS("analytics_reports", "analytics/reports", null, "time"),
    EXECUTION_CONTEXTS("execution_contexts", "execution-contexts", "_id", "createdAt"),
    CONTEXTS("contexts", "contexts", null, null),
    PROJECTS("projects", "projects", "id", null),
    PIPELINES("pipelines", "pipelines", null, null),
    STEP_TYPES("step_types", "step-types", null, null),
    HELM_REPOS("helm_repos", "helm/repos", "Name", "CreatedAt");

    final String tag;
    final String path;
    private final String identifier;
    private final String timestamp;

    CodefreshResource(String tag, String path, String identifier, String timestamp) {
        this.tag = tag;
        this.path = path;
        this.identifier = identifier;
        this.timestamp = timestamp;
    }

    static CodefreshResource from(String configured) {
        for (CodefreshResource resource : values()) {
            if (resource.tag.equals(configured)) {
                return resource;
            }
        }
        throw CodefreshConfig.invalid("resources", "contains an unsupported resource");
    }

    String id(JsonNode record) throws CodefreshReadException {
        switch (this) {
            case ANALYTICS_REPORTS:
                return null;
            case CONTEXTS:
            case PIPELINES:
            case STEP_TYPES:
                return requiredId(record.path("metadata").path("name"));
            case AGENTS:
                JsonNode agentId = record.path("id");
                return requiredId(
                        agentId.isNull() || agentId.isMissingNode()
                                ? record.path("name")
                                : agentId);
            case AUDIT:
                JsonNode auditId = record.path(identifier);
                return auditId.isIntegralNumber() ? auditId.asText() : requiredId(auditId);
            case HELM_REPOS:
            case ACCOUNT_SETTINGS:
                return optionalText(record.path(identifier), "record identifier");
            default:
                return requiredId(record.path(identifier));
        }
    }

    String time(JsonNode record) throws CodefreshReadException {
        return timestamp == null ? null : optionalText(record.path(timestamp), "record time");
    }

    private String requiredId(JsonNode node) throws CodefreshReadException {
        String id = optionalText(node, "record identifier");
        if (id == null || id.isEmpty()) {
            throw failure("response record has no native identifier");
        }
        return id;
    }

    private String optionalText(JsonNode node, String name) throws CodefreshReadException {
        if (node.isMissingNode() || node.isNull()) {
            return null;
        }
        if (!node.isTextual() || node.textValue().length() > 4096) {
            throw failure("invalid " + name);
        }
        return node.textValue();
    }

    CodefreshReadException failure(String reason) {
        return new CodefreshReadException(tag, reason);
    }
}
