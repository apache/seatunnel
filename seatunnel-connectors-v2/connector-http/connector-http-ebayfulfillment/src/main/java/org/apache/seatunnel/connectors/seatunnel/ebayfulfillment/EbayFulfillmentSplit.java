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
package org.apache.seatunnel.connectors.seatunnel.ebayfulfillment;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;

/**
 * Retains frozen modification bounds and exact native order-page publication progress.
 *
 * <p>Raw order objects and seller credentials are excluded from serialized state.
 */
final class EbayFulfillmentSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    final Instant end;
    boolean terminal;
    int pageCount, offset, row;
    String digest;

    EbayFulfillmentSplit(String scope, Instant end, boolean terminal) {
        this.scope = scope;
        this.end = end;
        this.terminal = terminal;
    }

    @Override
    public String splitId() {
        return "ebayfulfillment-orders";
    }

    /**
     * Rejects changed seller or date scope and malformed page state before authentication.
     *
     * <p>A terminal checkpoint has no page-local coordinates.
     */
    void validate(EbayFulfillmentConfig config) {
        if (!config.scope.equals(scope)
                || end == null
                || end.getNano() % 1000000 != 0
                || config.end != null && !config.end.equals(end)
                || pageCount < 0
                || pageCount > config.maxPages
                || offset < 0
                || row < 0
                || row >= config.pageSize
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || (row == 0) != (digest == null)
                || pageCount == 0 && offset != 0
                || terminal && (offset != 0 || row != 0 || pageCount != 0)
                || !terminal && !end.isAfter(config.start))
            throw EbayFulfillmentConfig.invalid("checkpoint scope or position");
    }

    EbayFulfillmentSplit copy() {
        EbayFulfillmentSplit copy = new EbayFulfillmentSplit(scope, end, terminal);
        copy.pageCount = pageCount;
        copy.offset = offset;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }
}
