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

/**
 * Lists the native CoinMarketCap operations and their version-specific paths.
 *
 * <p>The quotes operations use symbol lookups while the other collections are offset based.
 */
enum CoinMarketCapResource {
    CATEGORIES("categories", "/v1/cryptocurrency/categories", null),
    LISTING(
            "listing",
            "/v3/cryptocurrency/listings/latest",
            "/v1/cryptocurrency/listings/historical"),
    QUOTES("quotes", "/v3/cryptocurrency/quotes/latest", "/v3/cryptocurrency/quotes/historical"),
    FIAT("fiat", "/v1/fiat/map", null),
    EXCHANGE("exchange", "/v1/exchange/map", null);

    final String name;
    private final String currentPath;
    private final String historicalPath;

    CoinMarketCapResource(String name, String currentPath, String historicalPath) {
        this.name = name;
        this.currentPath = currentPath;
        this.historicalPath = historicalPath;
    }

    String path(boolean historical) {
        return historical && historicalPath != null ? historicalPath : currentPath;
    }

    int pageLimit(CoinMarketCapConfig config) {
        return this == LISTING && !config.historical
                ? Math.min(100, config.pageSize)
                : config.pageSize;
    }

    Failure failure(String reason) {
        return new Failure(name, reason);
    }

    /**
     * Reports a fixed local error category on the affected market data resource.
     *
     * <p>Provider payloads, query values and credentials are omitted.
     */
    static final class Failure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Failure(String resource, String reason) {
            super("CoinMarketCap " + resource + ": " + reason);
        }
    }
}
