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
package org.apache.seatunnel.connectors.seatunnel.facebookpages;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/**
 * Keeps frozen time, independent discovered IDs and exact native navigation/publication state.
 *
 * <p>Raw returned URLs and tokens never enter checkpoint state.
 */
final class FacebookPagesSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    final Instant upper;
    Map<String, List<String>> parents = new HashMap<>();
    Map<String, String> navigation = new HashMap<>();
    List<String> seen = new ArrayList<>();
    int resourceIndex, parentIndex, pageCount, row;
    String digest;

    @Override
    public String splitId() {
        return "facebookpages-0";
    }

    FacebookPagesSplit(String scope, Instant upper) {
        this.scope = scope;
        this.upper = upper;
    }

    List<String> parents(FacebookPagesResource r) {
        return parents.getOrDefault(r.key, List.of());
    }

    int parentCount(FacebookPagesConfig config) {
        FacebookPagesResource r = config.scanResources.get(resourceIndex);
        if (r == FacebookPagesResource.POST
                && config.postStart != null
                && !upper.isAfter(config.postStart)) return 0;
        return r.parent() != null
                ? parents(r.parent()).size()
                : r == FacebookPagesResource.PAGE_INSIGHTS ? config.windows(upper) : 1;
    }

    String parent(FacebookPagesConfig config) {
        FacebookPagesResource r = config.scanResources.get(resourceIndex);
        return r.parent() == null ? null : parents(r.parent()).get(parentIndex);
    }

    Instant windowStart(FacebookPagesConfig config) {
        return config.start == null ? null : config.start.plusSeconds(7776000L * parentIndex);
    }

    Instant windowEnd(FacebookPagesConfig config) {
        Instant end = windowStart(config).plusSeconds(7776000);
        return end.isAfter(upper) ? upper : end;
    }

    void skipEmptyParents(FacebookPagesConfig config) {
        while (resourceIndex < config.scanResources.size() && parentIndex >= parentCount(config)) {
            ++resourceIndex;
            parentIndex = pageCount = row = 0;
            digest = null;
            navigation.clear();
            seen.clear();
        }
    }
    /**
     * Rejects changed account/query scope and inconsistent frozen navigation before HTTP.
     *
     * <p>All nested collections are bounded and later copied independently.
     */
    void validate(FacebookPagesConfig config) {
        if (upper == null
                || !config.boundScope(upper).equals(scope)
                || config.end != null && !config.end.equals(upper)
                || parents == null
                || navigation == null
                || seen == null
                || resourceIndex < 0
                || resourceIndex > config.scanResources.size()
                || parentIndex < 0
                || pageCount < 0
                || pageCount >= config.maxPages
                || row < 0
                || row >= config.maxRows
                || (row == 0) != (digest == null)
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || seen.size() != pageCount
                || new HashSet<>(seen).size() != seen.size()
                || seen.stream().anyMatch(v -> v == null || !v.matches("[A-Za-z0-9_-]{43}"))
                || navigation.isEmpty() != (pageCount == 0))
            throw FacebookPagesConfig.invalid("checkpoint scope or publication position");
        config.windows(upper);
        long count = 0;
        for (Map.Entry<String, List<String>> entry : parents.entrySet()) {
            FacebookPagesResource r;
            try {
                r =
                        FacebookPagesResource.valueOf(
                                entry.getKey().toUpperCase(java.util.Locale.ROOT));
            } catch (IllegalArgumentException | NullPointerException bad) {
                throw FacebookPagesConfig.invalid("checkpoint discovery family");
            }
            List<String> ids = entry.getValue();
            if (!r.hidden
                    || !config.scanResources.contains(r)
                    || ids == null
                    || new HashSet<>(ids).size() != ids.size())
                throw FacebookPagesConfig.invalid("checkpoint parent list");
            for (String id : ids) FacebookPagesConfig.id(id);
            count += ids.size();
        }
        if (count > config.maxParents) throw FacebookPagesConfig.invalid("checkpoint max_parents");
        if (resourceIndex == config.scanResources.size()) {
            if (parentIndex != 0 || pageCount != 0 || row != 0)
                throw FacebookPagesConfig.invalid("terminal checkpoint");
            return;
        }
        if (parentIndex >= parentCount(config))
            throw FacebookPagesConfig.invalid("checkpoint parent or window");
        FacebookPagesApi.validateNavigation(config, this, navigation);
        if (pageCount > 0 && !seen.contains(FacebookPagesApi.navigationHash(navigation)))
            throw FacebookPagesConfig.invalid("checkpoint navigation history");
        if (config.scanResources.get(resourceIndex) == FacebookPagesResource.PAGE
                && (pageCount != 0 || row != 0))
            throw FacebookPagesConfig.invalid("checkpoint singleton page");
    }

    Map<String, List<String>> copyParents() {
        Map<String, List<String>> copy = new HashMap<>();
        parents.forEach((key, value) -> copy.put(key, new ArrayList<>(value)));
        return copy;
    }

    FacebookPagesSplit copy() {
        FacebookPagesSplit copy = new FacebookPagesSplit(scope, upper);
        copy.parents = copyParents();
        copy.navigation = new HashMap<>(navigation);
        copy.seen = new ArrayList<>(seen);
        copy.resourceIndex = resourceIndex;
        copy.parentIndex = parentIndex;
        copy.pageCount = pageCount;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }
}
