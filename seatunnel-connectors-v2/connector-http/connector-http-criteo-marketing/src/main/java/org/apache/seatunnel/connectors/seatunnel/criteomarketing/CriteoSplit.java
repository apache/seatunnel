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
package org.apache.seatunnel.connectors.seatunnel.criteomarketing;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.LocalDate;

/**
 * Captures the frozen report bounds and position within the current Criteo resource.
 *
 * <p>The split carries a digest and an offset only. Recovery rereads and checks the response before
 * emitting the remaining records.
 */
final class CriteoSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    private final String scope;
    private final int resourceCount;
    final LocalDate windowEnd;
    int resourceIndex;
    LocalDate from;
    LocalDate through;
    int row;
    String digest;

    CriteoSplit(CriteoConfig config, LocalDate windowEnd) {
        this(config.scope, config.resources.size(), windowEnd);
        if (config.resources.get(0) == CriteoResource.REPORT) {
            newWindow(config, config.start);
        }
    }

    private CriteoSplit(String scope, int resourceCount, LocalDate windowEnd) {
        this.scope = scope;
        this.resourceCount = resourceCount;
        this.windowEnd = windowEnd;
    }

    @Override
    public String splitId() {
        return "criteo-marketing-2026-07";
    }

    boolean finished() {
        return resourceIndex == resourceCount;
    }

    /**
     * Advances a bounded scan only after all rows of the accepted response have been collected.
     *
     * <p>The following report window begins on the day after the current inclusive end.
     */
    void advance(CriteoConfig config) {
        if (config.resources.get(resourceIndex) == CriteoResource.REPORT
                && through.isBefore(windowEnd)) {
            newWindow(config, through.plusDays(1));
            return;
        }
        ++resourceIndex;
        if (!finished() && config.resources.get(resourceIndex) == CriteoResource.REPORT) {
            newWindow(config, config.start);
        } else {
            from = null;
            through = null;
            clearResponse();
        }
    }

    /**
     * Narrows a saturated report before the reader can publish any record from it.
     *
     * <p>A saturated single day requires a narrower advertiser or ad set selection.
     */
    void narrow() {
        long span = through.toEpochDay() - from.toEpochDay() + 1;
        if (span == 1) {
            throw new CriteoException(
                    "daily report reached max_rows_per_response; narrow advertiser_ids or adset_ids");
        }
        through = from.plusDays(span / 2 - 1);
    }

    private void newWindow(CriteoConfig config, LocalDate start) {
        from = start;
        LocalDate candidate = start.plusDays(config.windowDays - 1L);
        through = candidate.isBefore(windowEnd) ? candidate : windowEnd;
        clearResponse();
    }

    private void clearResponse() {
        row = 0;
        digest = null;
    }

    /**
     * Returns an independent checkpoint with the exact accepted row boundary.
     *
     * <p>The provider response digest travels with the current range and next row.
     */
    CriteoSplit copy() {
        CriteoSplit copy = new CriteoSplit(scope, resourceCount, windowEnd);
        copy.resourceIndex = resourceIndex;
        copy.from = from;
        copy.through = through;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }

    /**
     * Rejects a changed scan or invalid restored state before any provider request.
     *
     * <p>The reader separately verifies the accepted response digest on replay.
     */
    void validate(CriteoConfig config) {
        if (!config.scope.equals(scope)) {
            throw new CriteoException("checkpoint credentials, filters, or resource scope changed");
        }
        boolean hasReport = config.resources.contains(CriteoResource.REPORT);
        if (resourceCount != config.resources.size()
                || resourceIndex < 0
                || resourceIndex > resourceCount
                || row < 0
                || row > config.rowLimit
                || (digest == null ? row != 0 : !digest.matches("[0-9a-f]{64}"))
                || (hasReport
                        ? windowEnd == null
                                || windowEnd.isBefore(config.start)
                                || (config.end != null && !config.end.equals(windowEnd))
                        : windowEnd != null)) {
            throw new CriteoException("invalid checkpoint scan or row position");
        }
        boolean report =
                !finished() && config.resources.get(resourceIndex) == CriteoResource.REPORT;
        if (report
                ? from == null
                        || through == null
                        || from.isBefore(config.start)
                        || through.isBefore(from)
                        || through.isAfter(windowEnd)
                        || through.toEpochDay() - from.toEpochDay() >= config.windowDays
                : from != null || through != null || (finished() && digest != null)) {
            throw new CriteoException("invalid checkpoint report window or completed position");
        }
    }
}
