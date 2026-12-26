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
package org.apache.seatunnel.connectors.seatunnel.exchangeratesapi;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.LocalDate;

/**
 * Stores frozen UTC bounds and the next uncommitted daily/snapshot request.
 *
 * <p>One response is at most one row, so there is no fictitious intra-record publication offset.
 */
final class ExchangeRatesApiSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    /** Binds restored progress to the configured credentials and query. */
    final String scope;
    /** Frozen UTC job date and inclusive end bound; neither is recomputed on restore. */
    final LocalDate today, end;
    /** Next request date, or end plus one after the split becomes terminal. */
    LocalDate next;

    boolean done;

    @Override
    public String splitId() {
        return "exchangeratesapi-0";
    }

    ExchangeRatesApiSplit(String scope, LocalDate today, LocalDate end, LocalDate next) {
        this.scope = scope;
        this.today = today;
        this.end = end;
        this.next = next;
    }

    /** Skips configured weekends and canonicalizes a date past the frozen end as terminal. */
    void normalize(ExchangeRatesApiConfig config) {
        if (!config.latest && config.ignoreWeekends)
            while (!next.isAfter(end) && ExchangeRatesApiConfig.weekend(next))
                next = next.plusDays(1);
        if (next.isAfter(end)) {
            done = true;
            next = end.plusDays(1);
        }
    }

    /** Advances only after an accepted quote or a validated, filtered latest snapshot. */
    void advance(ExchangeRatesApiConfig config) {
        if (config.latest) {
            done = true;
            next = end.plusDays(1);
        } else {
            next = next.plusDays(1);
            normalize(config);
        }
    }
    /**
     * Rejects changed credentials/mode/bounds and inconsistent pending or terminal dates.
     *
     * <p>Frozen UTC metadata is included in the binding and never resampled during restore.
     */
    void validate(ExchangeRatesApiConfig config) {
        if (today == null
                || end == null
                || next == null
                || !config.expectedEnd(today).equals(end)
                || !config.boundScope(today, end).equals(scope))
            throw ExchangeRatesApiConfig.invalid("checkpoint scope or frozen bounds");
        config.bounds(today, end);
        if (done) {
            if (!next.equals(end.plusDays(1)))
                throw ExchangeRatesApiConfig.invalid("terminal checkpoint");
        } else if (next.isBefore(config.start)
                || next.isAfter(end)
                || config.latest && !next.equals(config.start)
                || !config.latest && config.ignoreWeekends && ExchangeRatesApiConfig.weekend(next))
            throw ExchangeRatesApiConfig.invalid("checkpoint date position");
    }

    ExchangeRatesApiSplit copy() {
        ExchangeRatesApiSplit copy = new ExchangeRatesApiSplit(scope, today, end, next);
        copy.done = done;
        return copy;
    }
}
