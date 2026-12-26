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
package org.apache.seatunnel.connectors.seatunnel.elasticemail;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;

/**
 * Stores frozen report bounds and per-resource offset/publication state without data or API keys.
 *
 * <p>Only the event stream skips an empty time window; selected directories remain readable.
 */
final class ElasticEmailSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    final Instant end;
    int resourceIndex, pageCount, offset, row;
    String digest;

    ElasticEmailSplit(String scope, Instant end) {
        this.scope = scope;
        this.end = end;
    }

    @Override
    public String splitId() {
        return "elasticemail-account-scan";
    }

    void skipEmptyEvents(ElasticEmailConfig config) {
        while (resourceIndex < config.resources.size()
                && config.resources.get(resourceIndex) == ElasticEmailResource.EVENTS
                && !end.isAfter(config.start)) ++resourceIndex;
    }

    /**
     * Validates native fixed-step offsets, publication boundaries and the original account scope.
     *
     * <p>No request can start with inconsistent resource, range, digest or terminal coordinates.
     */
    void validate(ElasticEmailConfig config) {
        if (!config.scope.equals(scope)
                || end == null
                || end.getNano() != 0
                || config.end != null && !config.end.equals(end)
                || resourceIndex < 0
                || resourceIndex > config.resources.size()
                || pageCount < 0
                || pageCount > config.maxPages
                || offset < 0
                || row < 0
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || (row == 0) != (digest == null)
                || config.resources.contains(ElasticEmailResource.STATISTICS)
                        && config.statisticsFrom.isAfter(end))
            throw ElasticEmailConfig.invalid("checkpoint scope or position");
        if (resourceIndex == config.resources.size()) {
            if (pageCount != 0 || offset != 0 || row != 0)
                throw ElasticEmailConfig.invalid("terminal checkpoint");
            return;
        }
        ElasticEmailResource resource = config.resources.get(resourceIndex);
        int rowLimit =
                resource == ElasticEmailResource.STATISTICS
                        ? 1
                        : resource.paged
                                ? Math.min(config.pageSize, config.maxRows)
                                : config.maxRows;
        if (row >= rowLimit
                || resource.paged && offset != (long) pageCount * config.pageSize
                || !resource.paged && (pageCount != 0 || offset != 0)
                || resource == ElasticEmailResource.EVENTS && !end.isAfter(config.start))
            throw ElasticEmailConfig.invalid("checkpoint native position");
    }

    ElasticEmailSplit copy() {
        ElasticEmailSplit copy = new ElasticEmailSplit(scope, end);
        copy.resourceIndex = resourceIndex;
        copy.pageCount = pageCount;
        copy.offset = offset;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }
}
