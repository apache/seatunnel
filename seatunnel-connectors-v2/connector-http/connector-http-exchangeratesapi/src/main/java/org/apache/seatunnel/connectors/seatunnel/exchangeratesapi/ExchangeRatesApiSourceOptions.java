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

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines native marketplace authentication and explicit bounded history/latest request modes.
 *
 * <p>Default historical reads freeze completed UTC days instead of pretending latest is backfill.
 */
final class ExchangeRatesApiSourceOptions {
    static final Option<String> ACCESS_KEY =
            Options.key("access_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Marketplace API key sent only in the apikey header at api.apilayer.com.");
    static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Inclusive YYYY-MM-DD lower bound; historical mode starts no earlier than 1999-01-01.");
    static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional inclusive upper bound; omitted values freeze at UTC yesterday for historical or today for latest.");
    static final Option<String> MODE =
            Options.key("mode")
                    .stringType()
                    .defaultValue("historical")
                    .withDescription(
                            "historical requests each eligible date endpoint; latest reads one native latest snapshot filtered by quote date.");
    static final Option<String> BASE =
            Options.key("base")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional three-letter uppercase base; omitted values keep the provider default without currency conversion.");
    static final Option<Boolean> IGNORE_WEEKENDS =
            Options.key("ignore_weekends")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Skip weekend request dates in historical mode and weekend native quote dates in latest mode.");
    static final Option<List<String>> SYMBOLS =
            Options.key("symbols")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription(
                            "Optional distinct three-letter uppercase currency symbols, at most 200; empty requests all symbols.");
    static final Option<Integer> MAX_DAYS =
            Options.key("max_days")
                    .intType()
                    .defaultValue(20000)
                    .withDescription(
                            "Maximum historical calendar span including skipped weekends, from 1 to 100000 days.");
    static final Option<Integer> MAX_RATES =
            Options.key("max_rates_per_response")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Maximum native rates-map members, from 1 to 10000.");
    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(16777216)
                    .withDescription(
                            "Independent wire and decoded response byte caps, from 1024 to 67108864.");
    static final Option<Integer> CONNECT_TIMEOUT =
            Options.key("connect_timeout_ms")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("TCP connect timeout, from 100 to 300000 milliseconds.");
    static final Option<Integer> REQUEST_TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Per-attempt HTTPS deadline, from 100 to 300000 milliseconds.");
    static final Option<Integer> OPERATION_TIMEOUT =
            Options.key("operation_timeout_ms")
                    .intType()
                    .defaultValue(120000)
                    .withDescription(
                            "Whole-page read/retry/validation deadline, up to 600000 milliseconds.");
    static final Option<Integer> RETRIES =
            Options.key("max_retries")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Additional eligible read attempts, from 0 to 8.");
    static final Option<Integer> RETRY_DELAY =
            Options.key("max_retry_delay_ms")
                    .intType()
                    .defaultValue(60000)
                    .withDescription(
                            "Maximum accepted retry wait, from 250 to 600000 milliseconds.");
    static final Option<String> TRUST =
            Options.key("tls_trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional source-local single inline PEM or Base64 DER X.509 certificate.");

    static OptionRule rule() {
        return OptionRule.builder()
                .required(ACCESS_KEY, START_DATE)
                .optional(
                        END_DATE,
                        MODE,
                        BASE,
                        IGNORE_WEEKENDS,
                        SYMBOLS,
                        MAX_DAYS,
                        MAX_RATES,
                        MAX_BYTES,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        RETRIES,
                        RETRY_DELAY,
                        TRUST)
                .build();
    }

    private ExchangeRatesApiSourceOptions() {}
}
