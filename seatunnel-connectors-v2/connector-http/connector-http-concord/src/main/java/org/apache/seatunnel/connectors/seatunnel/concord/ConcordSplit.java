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
package org.apache.seatunnel.connectors.seatunnel.concord;

import org.apache.seatunnel.api.source.SourceSplit;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Immutable progress for Concord organization discovery and its child scans.
 *
 * <p>The saved scope carries organization IDs and a partial-page fingerprint. Records and
 * credentials are held only by the live reader.
 */
final class ConcordSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    static final int MAX_ORGANIZATIONS = 1024;
    static final int MAX_ROWS = 5000;

    final String scope;
    final List<String> organizations;
    final int organizationIndex;
    final int resourceIndex;
    final int coordinate;
    final long total;
    final int effectiveLimit;
    final int requests;
    final Set<String> previousIds;
    final String fingerprint;
    final int published;

    private ConcordSplit(
            String scope,
            List<String> organizations,
            int organizationIndex,
            int resourceIndex,
            int coordinate,
            long total,
            int effectiveLimit,
            int requests,
            Set<String> previousIds,
            String fingerprint,
            int published) {
        this.scope = scope;
        this.organizations = organizations;
        this.organizationIndex = organizationIndex;
        this.resourceIndex = resourceIndex;
        this.coordinate = coordinate;
        this.total = total;
        this.effectiveLimit = effectiveLimit;
        this.requests = requests;
        this.previousIds = previousIds;
        this.fingerprint = fingerprint;
        this.published = published;
    }

    static ConcordSplit first(ConcordConfig config) {
        return fresh(config.scope, List.of(), 0, -1, 0);
    }

    private static ConcordSplit fresh(
            String scope, List<String> ids, int organization, int resource, int requests) {
        return new ConcordSplit(
                scope, ids, organization, resource, 0, -1, 0, requests, Set.of(), null, 0);
    }

    @Override
    public String splitId() {
        return "concord-organizations";
    }

    boolean terminal(ConcordConfig config) {
        return resourceIndex == config.children.size();
    }

    ConcordResource resource(ConcordConfig config) {
        return resourceIndex == -1
                ? ConcordResource.USER_ORGANIZATIONS
                : config.children.get(resourceIndex);
    }

    String organization() {
        return organizations.get(organizationIndex);
    }

    ConcordSplit partial(String digest, int rows) {
        return new ConcordSplit(
                scope,
                organizations,
                organizationIndex,
                resourceIndex,
                coordinate,
                total,
                effectiveLimit,
                requests,
                previousIds,
                digest,
                rows);
    }

    ConcordSplit discovered(ConcordConfig config, List<String> ids) {
        if (ids.isEmpty() || config.children.isEmpty()) {
            return finished(config);
        }
        return fresh(scope, List.copyOf(ids), 0, 0, requests + 1);
    }

    ConcordSplit nextPage(int nextCoordinate, int limit, long count, Set<String> ids) {
        return new ConcordSplit(
                scope,
                organizations,
                organizationIndex,
                resourceIndex,
                nextCoordinate,
                count,
                limit,
                requests + 1,
                Set.copyOf(ids),
                null,
                0);
    }

    ConcordSplit afterResource(ConcordConfig config) {
        if (resourceIndex + 1 < config.children.size()) {
            return fresh(scope, organizations, organizationIndex, resourceIndex + 1, requests + 1);
        }
        if (organizationIndex + 1 < organizations.size()) {
            return fresh(scope, organizations, organizationIndex + 1, 0, requests + 1);
        }
        return finished(config);
    }

    private ConcordSplit finished(ConcordConfig config) {
        return fresh(scope, List.of(), 0, config.children.size(), requests + 1);
    }

    /**
     * Rejects incompatible saved scope, position and pagination mode before starting HTTPS.
     *
     * <p>A terminal position contains no organizations or provider paging state.
     */
    void validate(ConcordConfig config) {
        if (!config.scope.equals(scope)) {
            throw ConcordConfig.invalid("checkpoint", "read scope changed");
        }
        if (resourceIndex < -1
                || resourceIndex > config.children.size()
                || requests < 0
                || requests > config.maxRequests
                || published < 0
                || published > MAX_ROWS
                || (published == 0) != (fingerprint == null)
                || coordinate < 0
                || coordinate > (long) requests * config.pageSize
                || effectiveLimit < 0
                || effectiveLimit > config.pageSize
                || previousIds.size() > config.pageSize
                || organizations.size() > MAX_ORGANIZATIONS) {
            throw ConcordConfig.invalid("checkpoint", "invalid position");
        }
        if (resourceIndex == -1 || terminal(config)) {
            if (!organizations.isEmpty()
                    || organizationIndex != 0
                    || coordinate != 0
                    || total != -1
                    || effectiveLimit != 0
                    || !previousIds.isEmpty()
                    || (resourceIndex == -1 ? requests != 0 : published != 0)) {
                throw ConcordConfig.invalid("checkpoint", "invalid discovery or terminal position");
            }
            return;
        }
        Set<String> ids = new HashSet<>(organizations);
        if (organizationIndex < 0
                || organizationIndex >= organizations.size()
                || ids.size() != organizations.size()
                || ids.stream().anyMatch(id -> !ConcordConfig.organizationId(id))
                || !ConcordConfig.sortedOrganizations(ids).equals(organizations)
                || (!config.organizationIds.isEmpty()
                        && !config.organizationIds.equals(organizations))) {
            throw ConcordConfig.invalid("checkpoint", "invalid organization worklist");
        }
        ConcordResource resource = resource(config);
        if (coordinate == 0) {
            if (total != -1 || effectiveLimit != 0 || !previousIds.isEmpty()) {
                throw ConcordConfig.invalid("checkpoint", "invalid first page position");
            }
        } else if (resource.mode == ConcordResource.Mode.UNPAGED
                || effectiveLimit == 0
                || total
                        <= (resource.mode == ConcordResource.Mode.PAGE
                                ? (long) coordinate * effectiveLimit
                                : coordinate)
                || previousIds.isEmpty()
                || previousIds.size() > effectiveLimit) {
            throw ConcordConfig.invalid("checkpoint", "invalid native pagination state");
        }
    }
}
