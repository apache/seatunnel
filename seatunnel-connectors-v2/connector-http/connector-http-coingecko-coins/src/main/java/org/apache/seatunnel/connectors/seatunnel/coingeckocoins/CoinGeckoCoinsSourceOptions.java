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

package org.apache.seatunnel.connectors.seatunnel.coingeckocoins;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

/**
 * Defines the CoinGecko public, Demo and Pro source configuration.
 *
 * <p>The request scope determines which credentials, chart and date options apply.
 */
public final class CoinGeckoCoinsSourceOptions {
    public static final Option<String> COIN_ID =
            Options.key("coin_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("CoinGecko API identifier for one coin.");

    public static final Option<String> RESOURCE =
            Options.key("resource")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The selected market_chart or history collection.");

    public static final Option<String> API_PLAN =
            Options.key("api_plan")
                    .stringType()
                    .defaultValue("public")
                    .withDescription("One of public, demo or pro.");

    public static final Option<String> ACCESS_KEY =
            Options.key("access_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Demo or Pro access key, sent in the matching header only.");

    public static final Option<String> VS_CURRENCY =
            Options.key("vs_currency")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Quote currency for market_chart.");

    public static final Option<String> DAYS =
            Options.key("days")
                    .stringType()
                    .defaultValue("30")
                    .withDescription("Chart lookback as a positive day count or max.");

    public static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive first date for history, ISO or legacy day-month-year.");

    public static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive last date for history. Defaults to the last published UTC date.");

    public static final Option<Integer> MAX_HISTORY_DAYS =
            Options.key("max_history_days")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum requested daily history snapshots per batch.");

    public static final Option<Integer> CONNECT_TIMEOUT_MS =
            Options.key("connect_timeout_ms")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum TCP connection wait in milliseconds.");

    public static final Option<Integer> READ_TIMEOUT_MS =
            Options.key("read_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription("Maximum socket read wait in milliseconds.");

    public static final Option<Integer> REQUEST_DEADLINE_MS =
            Options.key("request_deadline_ms")
                    .intType()
                    .defaultValue(90000)
                    .withDescription("Maximum time for one GET and all retries in milliseconds.");

    public static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Attempts allowed for a retryable GET, including the first.");

    public static final Option<Integer> MAX_RESPONSE_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8 * 1024 * 1024)
                    .withDescription("Byte limit for the wire body and its decoded form.");

    public static final Option<String> TLS_TRUST_CERTIFICATE =
            Options.key("tls_trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Absolute path to engine-local PEM or DER trust anchors.");

    private CoinGeckoCoinsSourceOptions() {}
}
