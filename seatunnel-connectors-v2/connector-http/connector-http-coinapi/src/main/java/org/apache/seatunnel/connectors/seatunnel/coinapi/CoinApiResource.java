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
package org.apache.seatunnel.connectors.seatunnel.coinapi;

/**
 * Identifies the three CoinAPI historical operations and their timestamp fields.
 *
 * <p>Only the OHLCV endpoint accepts a candle period.
 */
enum CoinApiResource {
    OHLCV("ohlcv_historical_data", "ohlcv", "time_period_start"),
    TRADES("trades_historical_data", "trades", "time_exchange"),
    QUOTES("quotes_historical_data", "quotes", "time_exchange");

    final String name;
    final String route;
    final String eventField;

    CoinApiResource(String name, String route, String eventField) {
        this.name = name;
        this.route = route;
        this.eventField = eventField;
    }

    Failure failure(String reason) {
        return new Failure(name, reason);
    }

    /**
     * Reports a local failure category on a specific historical resource.
     *
     * <p>Request secrets and provider bodies are omitted from failure diagnostics.
     */
    static final class Failure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Failure(String resource, String reason) {
            super("CoinAPI " + resource + ": " + reason);
        }
    }
}
