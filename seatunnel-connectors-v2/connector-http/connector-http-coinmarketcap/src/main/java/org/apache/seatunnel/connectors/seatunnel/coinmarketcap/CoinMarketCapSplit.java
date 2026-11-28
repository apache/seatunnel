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
package org.apache.seatunnel.connectors.seatunnel.coinmarketcap;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;
import java.util.HashSet;
import java.util.Set;

/**
 * Stores the current resource, offset, and published row of a bounded market-data scan.
 *
 * <p>The historical quote end is frozen when the scan is created and checked on recovery.
 */
final class CoinMarketCapSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    private final String scope;
    private final int resourceCount;
    final Instant quoteEnd;

    int resourceIndex;
    int offset = 1;
    int page;
    int row;
    int acceptedPages;
    String digest;
    final Set<String> previous = new HashSet<>();

    CoinMarketCapSplit(CoinMarketCapConfig config, Instant quoteEnd) {
        this(config.scope, config.resources.size(), quoteEnd);
    }

    private CoinMarketCapSplit(String scope, int resourceCount, Instant quoteEnd) {
        this.scope = scope;
        this.resourceCount = resourceCount;
        this.quoteEnd = quoteEnd;
    }

    @Override
    public String splitId() {
        return "coinmarketcap-scan";
    }

    boolean finished() {
        return resourceIndex == resourceCount;
    }

    /**
     * Captures the scan independently of reader mutations.
     *
     * <p>Response values and credentials are represented only by fingerprints.
     */
    CoinMarketCapSplit copy() {
        CoinMarketCapSplit copy = new CoinMarketCapSplit(scope, resourceCount, quoteEnd);
        copy.resourceIndex = resourceIndex;
        copy.offset = offset;
        copy.page = page;
        copy.row = row;
        copy.acceptedPages = acceptedPages;
        copy.digest = digest;
        copy.previous.addAll(previous);
        return copy;
    }

    /**
     * Verifies query scope and offsets before accepting restored state.
     *
     * <p>The recorded page contents are checked after reissuing the bounded read.
     */
    void validate(CoinMarketCapConfig config) {
        if (!config.scope.equals(scope)) {
            throw failure("credentials, data type, resource, or query scope changed");
        }
        if (config.quoteHistory != (quoteEnd != null)
                || quoteEnd != null
                        && config.quotesEnd != null
                        && !quoteEnd.equals(config.quotesEnd)
                || quoteEnd != null
                        && config.quotesStart != null
                        && quoteEnd.isBefore(config.quotesStart)
                || resourceCount != config.resources.size()
                || resourceIndex < 0
                || resourceIndex > resourceCount
                || page < 0
                || page >= config.maxPages
                || acceptedPages < page + (digest == null ? 0 : 1)
                || acceptedPages > config.scanPages
                || digest == null && row != 0
                || digest != null && !validHash(digest)
                || previous.size() != page
                || previous.stream().anyMatch(value -> !validHash(value))) {
            throw failure("invalid quote bound or collection position");
        }
        if (finished()) {
            if (offset != 1 || page != 0 || row != 0 || digest != null) {
                throw failure("invalid completed position");
            }
            return;
        }
        CoinMarketCapResource resource = config.resources.get(resourceIndex);
        int limit = resource.pageLimit(config);
        if (row < 0
                || row > (resource == CoinMarketCapResource.QUOTES ? 500000 : limit)
                || offset < 1 + page
                || offset > 1 + page * limit
                || resource == CoinMarketCapResource.QUOTES && (offset != 1 || page != 0)) {
            throw failure("invalid saved offset or row");
        }
    }

    void nextPage(int rows) {
        previous.add(digest);
        ++page;
        offset += rows;
        row = 0;
        digest = null;
    }

    void nextResource() {
        ++resourceIndex;
        offset = 1;
        page = 0;
        row = 0;
        digest = null;
        previous.clear();
    }

    private static boolean validHash(String value) {
        return value != null
                && value.length() == 64
                && value.chars().allMatch(c -> c >= '0' && c <= '9' || c >= 'a' && c <= 'f');
    }

    private static CoinMarketCapResource.Failure failure(String reason) {
        return new CoinMarketCapResource.Failure("checkpoint", reason);
    }
}
