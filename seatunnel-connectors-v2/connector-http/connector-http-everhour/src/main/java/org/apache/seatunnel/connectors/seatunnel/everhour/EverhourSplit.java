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
package org.apache.seatunnel.connectors.seatunnel.everhour;

import org.apache.seatunnel.api.source.SourceSplit;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/**
 * Stores discovered project IDs and exact native page/publication progress.
 *
 * <p>The next 1-based native page is the number of committed full pages plus one.
 */
final class EverhourSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    List<String> projects = new ArrayList<>();
    int resourceIndex, parentIndex, pageCount, row;
    String digest;

    @Override
    public String splitId() {
        return "everhour-0";
    }

    EverhourSplit(String scope) {
        this.scope = scope;
    }

    int parentCount(EverhourConfig config) {
        return config.scanResources.get(resourceIndex).child ? projects.size() : 1;
    }

    String project(EverhourConfig config) {
        return config.scanResources.get(resourceIndex).child ? projects.get(parentIndex) : null;
    }

    void skipEmptyParents(EverhourConfig config) {
        while (resourceIndex < config.scanResources.size() && parentIndex >= parentCount(config)) {
            ++resourceIndex;
            parentIndex = 0;
            pageCount = 0;
            row = 0;
            digest = null;
        }
    }
    /**
     * Rejects changed scopes and inconsistent project, page, publication or terminal positions.
     *
     * <p>Validation occurs before restored credentials can be delivered to the provider.
     */
    void validate(EverhourConfig config) {
        if (!config.scope.equals(scope)
                || projects == null
                || projects.size() > config.maxProjects
                || new HashSet<>(projects).size() != projects.size()
                || resourceIndex < 0
                || resourceIndex > config.scanResources.size()
                || parentIndex < 0
                || pageCount < 0
                || pageCount >= config.maxPages
                || row < 0
                || row >= config.maxRows
                || (row == 0) != (digest == null)
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}"))
            throw EverhourConfig.invalid("checkpoint scope or publication position");
        for (String id : projects) EverhourConfig.parentId(id);
        if (resourceIndex == config.scanResources.size()) {
            if (parentIndex != 0 || pageCount != 0 || row != 0)
                throw EverhourConfig.invalid("terminal checkpoint");
            return;
        }
        if (parentIndex >= parentCount(config)
                || !config.scanResources.get(resourceIndex).paged && pageCount != 0)
            throw EverhourConfig.invalid("checkpoint resource or parent");
    }

    EverhourSplit copy() {
        EverhourSplit copy = new EverhourSplit(scope);
        copy.projects = new ArrayList<>(projects);
        copy.resourceIndex = resourceIndex;
        copy.parentIndex = parentIndex;
        copy.pageCount = pageCount;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }
}
