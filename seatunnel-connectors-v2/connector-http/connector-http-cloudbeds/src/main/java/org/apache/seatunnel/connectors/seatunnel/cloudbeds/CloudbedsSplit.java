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
package org.apache.seatunnel.connectors.seatunnel.cloudbeds;

import org.apache.seatunnel.api.source.SourceSplit;

import java.util.HashSet;
import java.util.Set;

/**
 * Immutable read position for one Cloudbeds resource and property at a time.
 *
 * <p>State contains page coordinates and bounded identity digests instead of provider records.
 */
final class CloudbedsSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    private static final int MAX_TOKENS = 4096;

    final String scope;
    final int resourceIndex;
    final int propertyIndex;
    final int page;
    final long total;
    final long consumed;
    /**
     * Native continuation and prior digests for the selected resource and property only.
     *
     * <p>The cursor can be reused by another scope, so history is reset at each boundary.
     */
    final String token;

    final Set<String> seenTokens;
    final Set<String> previousIds;
    final int requests;
    /**
     * Digest of the whole response when a checkpoint leaves a suffix unpublished.
     *
     * <p>Provider envelope changes also invalidate replay, even if the remaining rows match.
     */
    final String fingerprint;

    final int published;

    private CloudbedsSplit(
            String scope,
            int resourceIndex,
            int propertyIndex,
            int page,
            long total,
            long consumed,
            String token,
            Set<String> seenTokens,
            Set<String> previousIds,
            int requests,
            String fingerprint,
            int published) {
        this.scope = scope;
        this.resourceIndex = resourceIndex;
        this.propertyIndex = propertyIndex;
        this.page = page;
        this.total = total;
        this.consumed = consumed;
        this.token = token;
        this.seenTokens = seenTokens;
        this.previousIds = previousIds;
        this.requests = requests;
        this.fingerprint = fingerprint;
        this.published = published;
    }

    static CloudbedsSplit first(CloudbedsConfig config) {
        return start(config.scope, 0, 0, 0);
    }

    private static CloudbedsSplit start(String scope, int resource, int property, int requests) {
        return new CloudbedsSplit(
                scope, resource, property, 1, -1, 0, null, Set.of(), Set.of(), requests, null, 0);
    }

    @Override
    public String splitId() {
        return "cloudbeds-scan";
    }

    String property(CloudbedsConfig config) {
        return config.properties.isEmpty() ? null : config.properties.get(propertyIndex);
    }

    CloudbedsSplit partial(String digest, int offset) {
        return new CloudbedsSplit(
                scope,
                resourceIndex,
                propertyIndex,
                page,
                total,
                consumed,
                token,
                seenTokens,
                previousIds,
                requests,
                digest,
                offset);
    }

    /**
     * Commits continuation or advances to the next property or resource.
     *
     * <p>The new property begins with native first-page coordinates and an empty drift history.
     */
    CloudbedsSplit after(
            CloudbedsConfig config,
            CloudbedsResource resource,
            boolean more,
            long total,
            long consumed,
            String nextToken,
            Set<String> ids)
            throws CloudbedsReadException {
        if (!more) {
            if (propertyIndex + 1 < config.properties.size()) {
                return start(scope, resourceIndex, propertyIndex + 1, requests + 1);
            }
            return start(scope, resourceIndex + 1, 0, requests + 1);
        }
        Set<String> history = seenTokens;
        if (nextToken != null) {
            String digest = CloudbedsConfig.digest(nextToken);
            if (seenTokens.contains(digest)) {
                throw resource.failure("pagination token repeated");
            }
            if (seenTokens.size() >= MAX_TOKENS) {
                throw resource.failure("too many continuation tokens for one property");
            }
            Set<String> added = new HashSet<>(seenTokens);
            added.add(digest);
            history = Set.copyOf(added);
        }
        return new CloudbedsSplit(
                scope,
                resourceIndex,
                propertyIndex,
                page + 1,
                total,
                consumed,
                nextToken,
                history,
                Set.copyOf(ids),
                requests + 1,
                null,
                0);
    }

    /**
     * Checks restored scope and progress before the reader can contact the service.
     *
     * <p>An offset or token from a different pagination mode is never interpreted by this scan.
     */
    void validate(CloudbedsConfig config) {
        if (!config.scope.equals(scope)) {
            throw CloudbedsConfig.invalid("checkpoint", "read scope changed");
        }
        if (resourceIndex < 0
                || resourceIndex > config.resources.size()
                || propertyIndex < 0
                || propertyIndex >= Math.max(1, config.properties.size())
                || page < 1
                || page > requests + 1
                || requests < 0
                || requests > config.maxRequests
                || consumed < 0
                || published < 0
                || published > CloudbedsPage.MAX_UNPAGED_ROWS
                || (published == 0) != (fingerprint == null)
                || previousIds.size() > CloudbedsPage.MAX_UNPAGED_ROWS
                || seenTokens.size() > MAX_TOKENS
                || (token == null) != seenTokens.isEmpty()
                || (token != null && !seenTokens.contains(CloudbedsConfig.digest(token)))) {
            throw CloudbedsConfig.invalid("checkpoint", "invalid page progress");
        }
        if (page == 1
                && (token != null || total != -1 || consumed != 0 || !previousIds.isEmpty())) {
            throw CloudbedsConfig.invalid("checkpoint", "invalid first page progress");
        }
        if (resourceIndex == config.resources.size()) {
            if (page != 1 || propertyIndex != 0 || published != 0) {
                throw CloudbedsConfig.invalid("checkpoint", "invalid terminal position");
            }
            return;
        }
        CloudbedsResource.Pagination mode = config.resources.get(resourceIndex).pagination(config);
        if (page > 1
                && (mode == CloudbedsResource.Pagination.COMPLETE
                        || (mode == CloudbedsResource.Pagination.CURSOR && token == null)
                        || (mode == CloudbedsResource.Pagination.NUMBERED
                                && (token != null || total <= consumed)))) {
            throw CloudbedsConfig.invalid("checkpoint", "invalid pagination mode or position");
        }
    }
}
