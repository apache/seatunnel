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
package org.apache.seatunnel.connectors.seatunnel.clockify;

import org.apache.seatunnel.api.source.SourceSplit;

import java.util.List;
import java.util.Set;

/**
 * Immutable page and parent progress for one Clockify workspace.
 *
 * <p>Only the current parent page is retained while its children are visited. Neither credentials
 * nor complete provider records are serialized.
 */
final class ClockifySplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    final String scope;
    final int resourceIndex;
    final int page;
    final int variant;
    /**
     * Identifiers of the committed outer page whose children are still being read.
     *
     * <p>The page's continuation is applied only when all these child collections end.
     */
    final List<String> parents;

    final int parentIndex;
    final int childPage;
    final int childVariant;
    final boolean parentHasMore;
    /**
     * Prior page identity digests in their respective selector scopes.
     *
     * <p>Each child and status group starts with an empty history to avoid false drift.
     */
    final Set<String> previousIds;

    final Set<String> childPreviousIds;
    final int requests;
    /**
     * Full-response fingerprint for an unfinished page.
     *
     * <p>The digest includes the terminal header signal and records excluded from output.
     */
    final String fingerprint;

    final int published;

    private ClockifySplit(
            String scope,
            int resourceIndex,
            int page,
            int variant,
            List<String> parents,
            int parentIndex,
            int childPage,
            int childVariant,
            boolean parentHasMore,
            Set<String> previousIds,
            Set<String> childPreviousIds,
            int requests,
            String fingerprint,
            int published) {
        this.scope = scope;
        this.resourceIndex = resourceIndex;
        this.page = page;
        this.variant = variant;
        this.parents = parents;
        this.parentIndex = parentIndex;
        this.childPage = childPage;
        this.childVariant = childVariant;
        this.parentHasMore = parentHasMore;
        this.previousIds = previousIds;
        this.childPreviousIds = childPreviousIds;
        this.requests = requests;
        this.fingerprint = fingerprint;
        this.published = published;
    }

    static ClockifySplit first(ClockifyConfig config) {
        return outer(config.scope, 0, 1, 0, Set.of(), 0);
    }

    private static ClockifySplit outer(
            String scope, int index, int page, int variant, Set<String> previous, int requests) {
        return new ClockifySplit(
                scope, index, page, variant, List.of(), 0, 1, 0, false, previous, Set.of(),
                requests, null, 0);
    }

    @Override
    public String splitId() {
        return "clockify-scan";
    }

    ClockifyResource resource(ClockifyConfig config) {
        ClockifyResource outer = config.plan.get(resourceIndex);
        return parents.isEmpty() ? outer : outer.child(config);
    }

    int requestPage() {
        return parents.isEmpty() ? page : childPage;
    }

    String parent() {
        return parents.isEmpty() ? null : parents.get(parentIndex);
    }

    Set<String> priorIds() {
        return parents.isEmpty() ? previousIds : childPreviousIds;
    }

    ClockifySplit partial(String digest, int offset) {
        return new ClockifySplit(
                scope,
                resourceIndex,
                page,
                variant,
                parents,
                parentIndex,
                childPage,
                childVariant,
                parentHasMore,
                previousIds,
                childPreviousIds,
                requests,
                digest,
                offset);
    }

    /**
     * Commits one native response and selects the next child, page, status group, or resource.
     *
     * <p>The outer page is not repeated while finishing its already-discovered children.
     */
    ClockifySplit after(
            ClockifyConfig config,
            ClockifyResource resource,
            boolean more,
            Set<String> ids,
            List<String> discovered) {
        Set<String> retained = Set.copyOf(ids);
        if (parents.isEmpty()) {
            if (discovered.isEmpty()) {
                return nextOuter(config, more, retained);
            }
            return new ClockifySplit(
                    scope,
                    resourceIndex,
                    page,
                    variant,
                    List.copyOf(discovered),
                    0,
                    1,
                    0,
                    more,
                    retained,
                    Set.of(),
                    requests + 1,
                    null,
                    0);
        }
        if (more) {
            return inside(parentIndex, childPage + 1, childVariant, retained);
        }
        if (childVariant + 1 < resource.variants(config)) {
            return inside(parentIndex, 1, childVariant + 1, Set.of());
        }
        if (parentIndex + 1 < parents.size()) {
            return inside(parentIndex + 1, 1, 0, Set.of());
        }
        return nextOuter(config, parentHasMore, previousIds);
    }

    private ClockifySplit inside(int parentIndex, int page, int variant, Set<String> previous) {
        return new ClockifySplit(
                scope,
                resourceIndex,
                this.page,
                this.variant,
                parents,
                parentIndex,
                page,
                variant,
                parentHasMore,
                previousIds,
                previous,
                requests + 1,
                null,
                0);
    }

    private ClockifySplit nextOuter(ClockifyConfig config, boolean more, Set<String> previous) {
        if (more) {
            return outer(scope, resourceIndex, page + 1, variant, previous, requests + 1);
        }
        if (variant + 1 < config.plan.get(resourceIndex).variants(config)) {
            return outer(scope, resourceIndex, 1, variant + 1, Set.of(), requests + 1);
        }
        return outer(scope, resourceIndex + 1, 1, 0, Set.of(), requests + 1);
    }

    /**
     * Checks restored coordinates before they can construct a request.
     *
     * <p>A child position must remain inside its saved outer page and configured child scope.
     */
    void validate(ClockifyConfig config) {
        if (!config.scope.equals(scope)) {
            throw ClockifyConfig.invalid("checkpoint", "read scope changed");
        }
        if (resourceIndex < 0
                || resourceIndex > config.plan.size()
                || page < 1
                || page > requests + 1
                || variant < 0
                || requests < 0
                || requests > config.maxRequests
                || published < 0
                || published > config.pageSize
                || (published == 0) != (fingerprint == null)
                || previousIds.size() > config.pageSize
                || parents.size() > config.pageSize
                || childPreviousIds.size() > config.pageSize) {
            throw ClockifyConfig.invalid("checkpoint", "invalid page progress");
        }
        if (resourceIndex == config.plan.size()) {
            if (page != 1 || variant != 0 || published != 0 || !parents.isEmpty()) {
                throw ClockifyConfig.invalid("checkpoint", "invalid terminal progress");
            }
            return;
        }
        ClockifyResource outer = config.plan.get(resourceIndex);
        if (variant >= outer.variants(config)) {
            throw ClockifyConfig.invalid("checkpoint", "invalid status group");
        }
        if (parents.isEmpty()) {
            if (parentIndex != 0
                    || childPage != 1
                    || childVariant != 0
                    || parentHasMore
                    || !childPreviousIds.isEmpty()) {
                throw ClockifyConfig.invalid("checkpoint", "unexpected child progress");
            }
            return;
        }
        ClockifyResource child = outer.child(config);
        if (child == null
                || parentIndex < 0
                || parentIndex >= parents.size()
                || childPage < 1
                || childPage > requests + 1
                || childVariant < 0
                || childVariant >= child.variants(config)
                || parents.stream().anyMatch(id -> !ClockifyConfig.isId(id))) {
            throw ClockifyConfig.invalid("checkpoint", "invalid child progress");
        }
    }
}
