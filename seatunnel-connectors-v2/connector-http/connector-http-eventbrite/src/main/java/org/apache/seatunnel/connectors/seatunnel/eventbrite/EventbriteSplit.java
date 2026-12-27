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
package org.apache.seatunnel.connectors.seatunnel.eventbrite;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Saves frozen bounds, discovered ownership and bounded continuation/publication progress.
 *
 * <p>Only the current pagination cursor is retained in plain form; authentication tokens and
 * records are excluded.
 */
final class EventbriteSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    final Instant end;
    List<String> organizations = new ArrayList<>(), events = new ArrayList<>();
    Set<String> seen = new HashSet<>();
    int resourceIndex, parentIndex, pageCount, row;
    String cursor, digest;

    EventbriteSplit(String scope, Instant end) {
        this.scope = scope;
        this.end = end;
    }

    /** One split owns the full traversal, including every page restored from a checkpoint. */
    @Override
    public String splitId() {
        return "eventbrite";
    }

    int parentCount(EventbriteConfig config) {
        int level = config.scanResources.get(resourceIndex).level;
        return level == 0 ? 1 : level == 1 ? organizations.size() : events.size();
    }

    String organization(EventbriteConfig config) {
        int level = config.scanResources.get(resourceIndex).level;
        if (level == 0) return null;
        if (level == 1) return organizations.get(parentIndex);
        String pair = events.get(parentIndex);
        return pair.substring(0, pair.indexOf('/'));
    }

    String event(EventbriteConfig config) {
        if (config.scanResources.get(resourceIndex).level != 2) return null;
        String pair = events.get(parentIndex);
        return pair.substring(pair.indexOf('/') + 1);
    }

    void skipEmptyParents(EventbriteConfig config) {
        while (resourceIndex < config.scanResources.size()
                && (!config.active(config.scanResources.get(resourceIndex), end)
                        || parentIndex >= parentCount(config))) {
            ++resourceIndex;
            parentIndex = 0;
            pageCount = 0;
            cursor = null;
            seen.clear();
            row = 0;
            digest = null;
        }
    }
    /**
     * Rejects changed token/window scope, inconsistent cursors and malformed discovery
     * relationships.
     *
     * <p>History size is bounded by the committed page count and configured traversal budget.
     */
    void validate(EventbriteConfig config) {
        if (!config.scope.equals(scope)
                || end == null
                || end.getNano() != 0
                || config.end != null && !config.end.equals(end)
                || organizations == null
                || events == null
                || seen == null
                || organizations.size() > config.maxSubjects - events.size()
                || resourceIndex < 0
                || resourceIndex > config.scanResources.size()
                || parentIndex < 0
                || pageCount < 0
                || pageCount >= config.maxPages
                || row < 0
                || row >= config.maxRows
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || (row == 0) != (digest == null)
                || seen.size() != pageCount
                || (pageCount == 0) != (cursor == null)
                || cursor != null
                        && (!EventbriteConfig.validCursor(cursor)
                                || !seen.contains(EventbriteConfig.cursorHash(cursor))))
            throw EventbriteConfig.invalid("checkpoint scope or position");
        Set<String> orgs = new HashSet<>();
        for (String id : organizations)
            if (!EventbriteConfig.parentId(id).equals(id) || !orgs.add(id))
                throw EventbriteConfig.invalid("checkpoint organization");
        Set<String> pairs = new HashSet<>();
        for (String pair : events) {
            int slash = pair == null ? -1 : pair.indexOf('/');
            if (slash < 1 || !orgs.contains(pair.substring(0, slash)) || !pairs.add(pair))
                throw EventbriteConfig.invalid("checkpoint event relationship");
            EventbriteConfig.parentId(pair.substring(slash + 1));
        }
        for (String hash : seen)
            if (hash == null || !hash.matches("[A-Za-z0-9_-]{43}"))
                throw EventbriteConfig.invalid("checkpoint cursor history");
        if (resourceIndex == config.scanResources.size()) {
            if (parentIndex != 0 || pageCount != 0 || row != 0)
                throw EventbriteConfig.invalid("terminal checkpoint");
            return;
        }
        EventbriteResource resource = config.scanResources.get(resourceIndex);
        if (!config.active(resource, end)
                || parentIndex >= parentCount(config)
                || resource.field == null && (pageCount != 0 || row != 0))
            throw EventbriteConfig.invalid("checkpoint resource or parent");
    }

    EventbriteSplit copy() {
        EventbriteSplit copy = new EventbriteSplit(scope, end);
        copy.organizations = new ArrayList<>(organizations);
        copy.events = new ArrayList<>(events);
        copy.seen = new HashSet<>(seen);
        copy.resourceIndex = resourceIndex;
        copy.parentIndex = parentIndex;
        copy.pageCount = pageCount;
        copy.row = row;
        copy.cursor = cursor;
        copy.digest = digest;
        return copy;
    }
}
