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
package org.apache.seatunnel.connectors.seatunnel.eventzilla;

import org.apache.seatunnel.api.source.SourceSplit;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/**
 * Stores discovered event ownership and exact offset/publication progress.
 *
 * <p>Offset is not inferred from page size because native pagination can report a smaller limit.
 */
final class EventzillaSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    List<String> events = new ArrayList<>();
    int resourceIndex, parentIndex, pageCount, row;
    long offset;
    String digest;

    @Override
    public String splitId() {
        return "eventzilla-0";
    }

    EventzillaSplit(String scope) {
        this.scope = scope;
    }

    int parentCount(EventzillaConfig config) {
        return config.scanResources.get(resourceIndex).child ? events.size() : 1;
    }

    String event(EventzillaConfig config) {
        return config.scanResources.get(resourceIndex).child ? events.get(parentIndex) : null;
    }

    void skipEmptyParents(EventzillaConfig config) {
        while (resourceIndex < config.scanResources.size() && parentIndex >= parentCount(config)) {
            ++resourceIndex;
            parentIndex = 0;
            pageCount = 0;
            offset = 0;
            row = 0;
            digest = null;
        }
    }
    /**
     * Rejects inconsistent scope, offsets, ownership and terminal positions before credentials
     * travel.
     *
     * <p>Every committed nonterminal page advances by at least one and at most page_size records.
     */
    void validate(EventzillaConfig config) {
        if (!config.scope.equals(scope)
                || events == null
                || events.size() > config.maxEvents
                || new HashSet<>(events).size() != events.size()
                || resourceIndex < 0
                || resourceIndex > config.scanResources.size()
                || parentIndex < 0
                || pageCount < 0
                || pageCount >= config.maxPages
                || offset < pageCount
                || offset > (long) pageCount * config.pageSize
                || row < 0
                || row >= config.maxRows
                || (row == 0) != (digest == null)
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}"))
            throw EventzillaConfig.invalid("checkpoint scope or publication position");
        for (String id : events) EventzillaConfig.parentId(id);
        if (resourceIndex == config.scanResources.size()) {
            if (parentIndex != 0 || pageCount != 0 || row != 0)
                throw EventzillaConfig.invalid("terminal checkpoint");
            return;
        }
        if (parentIndex >= parentCount(config)
                || !config.scanResources.get(resourceIndex).paged
                        && (pageCount != 0 || offset != 0))
            throw EventzillaConfig.invalid("checkpoint resource or parent");
    }

    EventzillaSplit copy() {
        EventzillaSplit copy = new EventzillaSplit(scope);
        copy.events = new ArrayList<>(events);
        copy.resourceIndex = resourceIndex;
        copy.parentIndex = parentIndex;
        copy.pageCount = pageCount;
        copy.row = row;
        copy.offset = offset;
        copy.digest = digest;
        return copy;
    }
}
