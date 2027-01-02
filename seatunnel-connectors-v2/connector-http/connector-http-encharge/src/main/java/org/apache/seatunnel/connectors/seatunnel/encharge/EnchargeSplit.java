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
package org.apache.seatunnel.connectors.seatunnel.encharge;

import org.apache.seatunnel.api.source.SourceSplit;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/**
 * Saves bounded segment discovery and exact offset/publication coordinates without credentials.
 *
 * <p>A complete discovered segment page is committed with its last published row.
 */
final class EnchargeSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    List<String> segments = new ArrayList<>();
    int resourceIndex, parentIndex, pageCount, offset, row;
    String digest;

    EnchargeSplit(String scope) {
        this.scope = scope;
    }

    @Override
    public String splitId() {
        return "encharge-account-scan";
    }

    int parentCount(EnchargeConfig config) {
        return config.scanResources.get(resourceIndex) == EnchargeResource.SEGMENT_PEOPLE
                ? segments.size()
                : 1;
    }

    void skipEmptyParents(EnchargeConfig config) {
        while (resourceIndex < config.scanResources.size() && parentIndex >= parentCount(config)) {
            ++resourceIndex;
            parentIndex = 0;
        }
    }
    /**
     * Rejects changed account scope, malformed segment IDs and inconsistent native positions.
     *
     * <p>Terminal state retains no page-local cursor or unpublished output.
     */
    void validate(EnchargeConfig config) {
        if (!config.scope.equals(scope)
                || segments == null
                || segments.size() > config.maxSegments
                || new HashSet<>(segments).size() != segments.size()
                || resourceIndex < 0
                || resourceIndex > config.scanResources.size()
                || parentIndex < 0
                || pageCount < 0
                || pageCount >= config.maxPages
                || offset < 0
                || row < 0
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || (row == 0) != (digest == null))
            throw EnchargeConfig.invalid("checkpoint scope or position");
        for (String id : segments) {
            if (id == null || id.length() > 128 || !id.matches("-?(0|[1-9][0-9]*)(\\.[0-9]+)?"))
                throw EnchargeConfig.invalid("checkpoint segment");
            if (!EnchargeConfig.numericId(new java.math.BigDecimal(id)).equals(id))
                throw EnchargeConfig.invalid("checkpoint segment");
        }
        if (resourceIndex == config.scanResources.size()) {
            if (parentIndex != 0 || pageCount != 0 || offset != 0 || row != 0)
                throw EnchargeConfig.invalid("terminal checkpoint");
            return;
        }
        EnchargeResource resource = config.scanResources.get(resourceIndex);
        int rowLimit =
                resource == EnchargeResource.ACCOUNTS
                        ? 1
                        : resource.paged
                                ? Math.min(config.pageSize, config.maxRows)
                                : config.maxRows;
        if (parentIndex >= parentCount(config)
                || row >= rowLimit
                || resource.paged && offset != (long) pageCount * config.pageSize
                || !resource.paged && (pageCount != 0 || offset != 0))
            throw EnchargeConfig.invalid("checkpoint native position");
    }

    EnchargeSplit copy() {
        EnchargeSplit copy = new EnchargeSplit(scope);
        copy.segments = new ArrayList<>(segments);
        copy.resourceIndex = resourceIndex;
        copy.parentIndex = parentIndex;
        copy.pageCount = pageCount;
        copy.offset = offset;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }
}
