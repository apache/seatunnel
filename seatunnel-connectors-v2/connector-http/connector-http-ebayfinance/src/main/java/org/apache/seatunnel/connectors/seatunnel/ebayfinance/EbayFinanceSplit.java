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
package org.apache.seatunnel.connectors.seatunnel.ebayfinance;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Duration;
import java.time.Instant;

/**
 * Stores frozen date-slice and native offset progress without provider records or credentials.
 *
 * <p>A digest protects the entire raw page whenever a publication chunk is only partially emitted.
 */
final class EbayFinanceSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    final Instant end;
    Instant sliceStart;
    int resourceIndex, pageCount, offset, row;
    String digest;

    EbayFinanceSplit(String scope, Instant end, Instant sliceStart, int resourceIndex) {
        this.scope = scope;
        this.end = end;
        this.sliceStart = sliceStart;
        this.resourceIndex = resourceIndex;
    }

    @Override
    public String splitId() {
        return "ebayfinance-single-scan";
    }

    Instant sliceEnd(EbayFinanceConfig config) {
        Instant next = sliceStart.plus(Duration.ofDays(config.windowDays));
        return next.isBefore(end) ? next : end;
    }

    /**
     * Rejects incompatible scopes and impossible slice coordinates before any token request.
     *
     * <p>A terminal checkpoint has no page-local state and always retains the original upper bound.
     */
    void validate(EbayFinanceConfig config) {
        if (!config.scope.equals(scope)
                || end == null
                || sliceStart == null
                || end.getNano() % 1000000 != 0
                || config.end != null && !config.end.equals(end)
                || resourceIndex < 0
                || resourceIndex > config.resources.size()
                || pageCount < 0
                || pageCount > config.maxPages
                || offset < 0
                || row < 0
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || (row == 0) != (digest == null))
            throw EbayFinanceConfig.invalid("checkpoint scope or position");
        if (resourceIndex == config.resources.size()) {
            if (pageCount != 0 || offset != 0 || !sliceStart.equals(config.start))
                throw EbayFinanceConfig.invalid("terminal checkpoint");
            return;
        }
        int size = Math.min(config.pageSize, config.resources.get(resourceIndex).maxPage);
        if (!end.isAfter(config.start)
                || sliceStart.isBefore(config.start)
                || !sliceStart.isBefore(end)
                || sliceStart.getNano() % 1000000 != 0
                || row >= size
                || pageCount == 0 && (offset != 0 || !sliceStart.equals(config.start)))
            throw EbayFinanceConfig.invalid("checkpoint position");
        try {
            if (Duration.between(config.start, sliceStart).toMillis()
                            % Duration.ofDays(config.windowDays).toMillis()
                    != 0) throw EbayFinanceConfig.invalid("checkpoint slice alignment");
        } catch (ArithmeticException invalid) {
            throw EbayFinanceConfig.invalid("checkpoint slice distance");
        }
    }

    EbayFinanceSplit copy() {
        EbayFinanceSplit copy = new EbayFinanceSplit(scope, end, sliceStart, resourceIndex);
        copy.pageCount = pageCount;
        copy.offset = offset;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }
}
