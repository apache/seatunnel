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

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Immutable Codefresh traversal, active page prefix and analytics discovery state.
 *
 * <p>Builds carry one hash per committed page so a restored worker can reconstruct a fresh server
 * cursor. Credential, response bodies and the previous session are worker-local.
 */
final class CodefreshSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    static final int MAX_BUILD_HISTORY = 4096;

    final String scope;
    final Instant dateEnd;
    final int resourceIndex;
    final int coordinate;
    final int requests;
    final Set<String> previousIds;

    /**
     * Ordered fingerprints of the build pages already emitted or intentionally empty.
     *
     * <p>The cursor can be reconstructed without persisting its previous server-side handle.
     */
    final List<String> buildPages;

    /**
     * Report names frozen at discovery, or an empty list before discovery is committed.
     *
     * <p>Restoring a child request never relies on discovery order after the checkpoint.
     */
    final List<String> reportNames;

    final int reportIndex;
    final String fingerprint;
    final int published;

    private CodefreshSplit(
            String scope,
            Instant dateEnd,
            int resourceIndex,
            int coordinate,
            int requests,
            Set<String> previousIds,
            List<String> buildPages,
            List<String> reportNames,
            int reportIndex,
            String fingerprint,
            int published) {
        this.scope = scope;
        this.dateEnd = dateEnd;
        this.resourceIndex = resourceIndex;
        this.coordinate = coordinate;
        this.requests = requests;
        this.previousIds = previousIds;
        this.buildPages = buildPages;
        this.reportNames = reportNames;
        this.reportIndex = reportIndex;
        this.fingerprint = fingerprint;
        this.published = published;
    }

    static CodefreshSplit first(CodefreshConfig config) {
        return fresh(config, config.scanEnd(), 0, 0);
    }

    private static CodefreshSplit fresh(
            CodefreshConfig config, Instant dateEnd, int resourceIndex, int requests) {
        int first =
                resourceIndex < config.resources.size()
                                && config.resources.get(resourceIndex) == CodefreshResource.BUILDS
                        ? 1
                        : 0;
        return new CodefreshSplit(
                config.scope,
                dateEnd,
                resourceIndex,
                first,
                requests,
                Set.of(),
                List.of(),
                List.of(),
                0,
                null,
                0);
    }

    @Override
    public String splitId() {
        return "codefresh-scan";
    }

    CodefreshSplit partial(String digest, int offset) {
        return new CodefreshSplit(
                scope,
                dateEnd,
                resourceIndex,
                coordinate,
                requests,
                previousIds,
                buildPages,
                reportNames,
                reportIndex,
                digest,
                offset);
    }

    CodefreshSplit nextResource(CodefreshConfig config) {
        return fresh(config, dateEnd, resourceIndex + 1, requests + 1);
    }

    CodefreshSplit nextPage(int coordinate, Set<String> ids) {
        return new CodefreshSplit(
                scope,
                dateEnd,
                resourceIndex,
                coordinate,
                requests + 1,
                Set.copyOf(ids),
                buildPages,
                List.of(),
                0,
                null,
                0);
    }

    CodefreshSplit nextBuild(String digest, Set<String> ids) {
        List<String> prefix = new ArrayList<>(buildPages);
        prefix.add(digest);
        return new CodefreshSplit(
                scope,
                dateEnd,
                resourceIndex,
                coordinate + 1,
                requests + 1,
                ids.isEmpty() ? previousIds : Set.copyOf(ids),
                List.copyOf(prefix),
                List.of(),
                0,
                null,
                0);
    }

    CodefreshSplit afterDiscovery(CodefreshConfig config, List<String> names) {
        if (names.isEmpty()) {
            return nextResource(config);
        }
        return new CodefreshSplit(
                scope,
                dateEnd,
                resourceIndex,
                0,
                requests + 1,
                Set.of(),
                List.of(),
                List.copyOf(names),
                0,
                null,
                0);
    }

    CodefreshSplit afterReport(CodefreshConfig config) {
        if (reportIndex + 1 == reportNames.size()) {
            return nextResource(config);
        }
        return new CodefreshSplit(
                scope,
                dateEnd,
                resourceIndex,
                0,
                requests + 1,
                Set.of(),
                List.of(),
                reportNames,
                reportIndex + 1,
                null,
                0);
    }

    /**
     * Validates every saved position before the reader starts network activity.
     *
     * <p>Page counters and child state must match the actual pagination mode.
     */
    void validate(CodefreshConfig config) {
        if (!config.scope.equals(scope)) {
            throw CodefreshConfig.invalid("checkpoint", "read scope changed");
        }
        if ((config.start == null && dateEnd != null)
                || (config.start != null && (dateEnd == null || !dateEnd.isAfter(config.start)))
                || (config.end != null && !config.end.equals(dateEnd))
                || (dateEnd != null && dateEnd.getNano() % 1000000 != 0)
                || resourceIndex < 0
                || resourceIndex > config.resources.size()
                || requests < resourceIndex
                || requests > config.maxRequests
                || coordinate < 0
                || coordinate > (long) requests * config.pageSize + 1
                || published < 0
                || published > CodefreshPage.MAX_ROWS
                || (published == 0) != (fingerprint == null)
                || previousIds.size() > config.pageSize
                || buildPages.size() > Math.min(requests, MAX_BUILD_HISTORY)
                || reportNames.size() > CodefreshPage.MAX_REPORTS) {
            throw CodefreshConfig.invalid("checkpoint", "invalid scan progress");
        }
        if (resourceIndex == config.resources.size()) {
            if (coordinate != 0
                    || published != 0
                    || !buildPages.isEmpty()
                    || !reportNames.isEmpty()
                    || reportIndex != 0
                    || !previousIds.isEmpty()) {
                throw CodefreshConfig.invalid("checkpoint", "invalid terminal position");
            }
            return;
        }
        CodefreshResource resource = config.resources.get(resourceIndex);
        boolean builds = resource == CodefreshResource.BUILDS;
        boolean reports = resource == CodefreshResource.ANALYTICS_REPORTS;
        boolean offset =
                resource == CodefreshResource.PROJECTS
                        || resource == CodefreshResource.PIPELINES
                        || resource == CodefreshResource.STEP_TYPES;
        boolean page = builds || resource == CodefreshResource.AUDIT;
        if ((builds && (coordinate != buildPages.size() + 1 || coordinate > requests + 1))
                || (!builds && !buildPages.isEmpty())
                || (!reports && !reportNames.isEmpty())
                || reportIndex < 0
                || reportIndex >= Math.max(1, reportNames.size())
                || (reports
                        && (new HashSet<>(reportNames).size() != reportNames.size()
                                || reportNames.stream()
                                        .anyMatch(name -> !CodefreshConfig.segment(name))))
                || (!offset && !page && (coordinate != 0 || !previousIds.isEmpty()))
                || (resource == CodefreshResource.AUDIT && coordinate > requests)) {
            throw CodefreshConfig.invalid("checkpoint", "invalid resource pagination state");
        }
    }
}
