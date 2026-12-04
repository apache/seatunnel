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
package org.apache.seatunnel.connectors.seatunnel.dwolla;

import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.connectors.seatunnel.dwolla.DwollaPagination.Continuation;

import java.io.Serializable;
import java.time.Instant;

/**
 * Stores a frozen creation window and detached HAL page positions.
 *
 * <p>Funding sources retain both the enclosing customer page and an active child read.
 */
final class DwollaSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    private static final String ID = "dwolla-single-scan";
    final String scope;
    final Instant end;
    final Position top = new Position();
    final Position child = new Position();
    int resourceIndex;
    String customerId;
    int parentCount;

    DwollaSplit(String scope, Instant end) {
        this.scope = scope;
        this.end = end;
    }

    @Override
    public String splitId() {
        return ID;
    }

    void skipEmptyWindow(DwollaConfig config) {
        if (!end.isAfter(config.start)) {
            while (resourceIndex < config.resources.size()
                    && config.resources.get(resourceIndex).dated) {
                ++resourceIndex;
            }
        }
    }

    /**
     * Rejects scope changes and corrupt positions before any authentication or data request.
     *
     * <p>An active funding child requires a valid customer and a verified parent page.
     */
    void validate(DwollaConfig config) {
        if (!config.scope.equals(scope)
                || end == null
                || config.end != null && !config.end.equals(end)
                || resourceIndex < 0
                || resourceIndex > config.resources.size()
                || parentCount < 0
                || parentCount > config.maxCustomerPartitions
                || !top.valid(config)
                || !child.valid(config)) {
            throw DwollaConfig.invalid("checkpoint scope or position");
        }
        boolean terminal = resourceIndex == config.resources.size();
        DwollaResource resource = terminal ? null : config.resources.get(resourceIndex);
        boolean funding = resource == DwollaResource.FUNDING_SOURCES;
        boolean activeParent = customerId != null;
        if (terminal && !top.empty()
                || !terminal && resource.dated && !end.isAfter(config.start)
                || !funding && (activeParent || parentCount != 0 || !child.empty())
                || !activeParent && !child.empty()
                || activeParent
                        && (!DwollaResource.validCustomer(customerId)
                                || top.digest == null
                                || parentCount >= config.maxCustomerPartitions)
                || (child.row == 0) != (child.digest == null)
                || !activeParent && (top.row == 0) != (top.digest == null)) {
            throw DwollaConfig.invalid("checkpoint scope or position");
        }
    }

    DwollaSplit copy() {
        DwollaSplit result = new DwollaSplit(scope, end);
        result.resourceIndex = resourceIndex;
        result.customerId = customerId;
        result.parentCount = parentCount;
        result.top.copyFrom(top);
        result.child.copyFrom(child);
        return result;
    }

    /**
     * Represents the native offset and limit for one pageable endpoint.
     *
     * <p>A nonzero row contains a digest for the complete page being published.
     */
    static final class Position implements Serializable {
        private static final long serialVersionUID = 1L;
        long offset;
        int limit;
        int pageCount;
        int row;
        String digest;

        void advance(Continuation next) {
            offset = next.offset;
            limit = next.limit;
            ++pageCount;
            row = 0;
            digest = null;
        }

        void clear() {
            offset = 0;
            limit = 0;
            pageCount = 0;
            row = 0;
            digest = null;
        }

        boolean empty() {
            return pageCount == 0 && row == 0 && digest == null;
        }

        private boolean valid(DwollaConfig config) {
            return pageCount >= 0
                    && pageCount <= config.maxPages
                    && row >= 0
                    && row < config.maxRows
                    && (digest == null || digest.matches("[A-Za-z0-9_-]{43}"))
                    && (pageCount == 0
                            ? offset == 0 && limit == 0
                            : offset > 0 && limit >= 1 && limit <= 200);
        }

        private void copyFrom(Position source) {
            offset = source.offset;
            limit = source.limit;
            pageCount = source.pageCount;
            row = source.row;
            digest = source.digest;
        }
    }
}
