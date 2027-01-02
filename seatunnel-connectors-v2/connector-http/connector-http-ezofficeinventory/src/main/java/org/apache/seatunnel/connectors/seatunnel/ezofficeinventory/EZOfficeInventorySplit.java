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
package org.apache.seatunnel.connectors.seatunnel.ezofficeinventory;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/**
 * Keeps frozen time scope, three independently discovered sequence lists and exact page progress.
 *
 * <p>Parent discovery is committed only when its complete page has been published.
 */
final class EZOfficeInventorySplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    final Instant upper;
    Map<String, List<String>> parents = new HashMap<>();
    int resourceIndex, parentIndex, pageCount, row;
    String digest;

    EZOfficeInventorySplit(String scope, Instant upper) {
        this.scope = scope;
        this.upper = upper;
    }

    @Override
    public String splitId() {
        return "ezofficeinventory-0";
    }

    List<String> parents(EZOfficeInventoryResource resource) {
        return parents.getOrDefault(resource.key, List.of());
    }

    int parentCount(EZOfficeInventoryConfig config) {
        EZOfficeInventoryResource r = config.scanResources.get(resourceIndex);
        return r.history() ? (upper.isAfter(config.start) ? parents(r.parent()).size() : 0) : 1;
    }

    String parent(EZOfficeInventoryConfig config) {
        EZOfficeInventoryResource r = config.scanResources.get(resourceIndex);
        return r.history() ? parents(r.parent()).get(parentIndex) : null;
    }

    void skipEmptyParents(EZOfficeInventoryConfig config) {
        while (resourceIndex < config.scanResources.size() && parentIndex >= parentCount(config)) {
            ++resourceIndex;
            parentIndex = pageCount = row = 0;
            digest = null;
        }
    }
    /**
     * Validates frozen scope and finite parent/publication positions before authenticated reads.
     *
     * <p>Terminal progress must not retain an unfinished parent or partial response.
     */
    void validate(EZOfficeInventoryConfig config) {
        if (upper == null
                || !config.boundScope(upper).equals(scope)
                || config.end != null && !config.end.equals(upper)
                || parents == null
                || resourceIndex < 0
                || resourceIndex > config.scanResources.size()
                || parentIndex < 0
                || pageCount < 0
                || pageCount >= config.maxPages
                || row < 0
                || row >= config.maxRows
                || (row == 0) != (digest == null)
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}"))
            throw EZOfficeInventoryConfig.invalid("checkpoint scope or publication position");
        long count = 0;
        for (Map.Entry<String, List<String>> entry : parents.entrySet()) {
            EZOfficeInventoryResource r;
            try {
                r =
                        EZOfficeInventoryResource.valueOf(
                                entry.getKey().toUpperCase(java.util.Locale.ROOT));
            } catch (IllegalArgumentException | NullPointerException bad) {
                throw EZOfficeInventoryConfig.invalid("checkpoint parent family");
            }
            List<String> ids = entry.getValue();
            if (!config.discovers(r) || ids == null || new HashSet<>(ids).size() != ids.size())
                throw EZOfficeInventoryConfig.invalid("checkpoint parent list");
            for (String id : ids) EZOfficeInventoryConfig.sequence(id);
            count += ids.size();
        }
        if (count > config.maxParents)
            throw EZOfficeInventoryConfig.invalid("checkpoint max_parents");
        if (resourceIndex == config.scanResources.size()) {
            if (parentIndex != 0 || pageCount != 0 || row != 0)
                throw EZOfficeInventoryConfig.invalid("terminal checkpoint");
            return;
        }
        EZOfficeInventoryResource r = config.scanResources.get(resourceIndex);
        if (parentIndex >= parentCount(config) || row >= r.pageSize())
            throw EZOfficeInventoryConfig.invalid("checkpoint resource or parent");
    }

    Map<String, List<String>> copyParents() {
        Map<String, List<String>> copy = new HashMap<>();
        parents.forEach((key, value) -> copy.put(key, new ArrayList<>(value)));
        return copy;
    }

    EZOfficeInventorySplit copy() {
        EZOfficeInventorySplit copy = new EZOfficeInventorySplit(scope, upper);
        copy.parents = copyParents();
        copy.resourceIndex = resourceIndex;
        copy.parentIndex = parentIndex;
        copy.pageCount = pageCount;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }
}
