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

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines CoinAPI history, authentication, time-slice and transport options.
 *
 * <p>The API key uses SeaTunnel's masked token option.
 */
public final class CoinApiSourceOptions {
    public static final Option<String> TOKEN =
            text("token", "CoinAPI key sent in the X-CoinAPI-Key header.");
    public static final Option<String> SYMBOL =
            text("symbol_id", "Native CoinAPI symbol ID for the history operations.");
    public static final Option<String> START =
            text("start_date", "Inclusive timestamp for the requested history.");
    public static final Option<String> END =
            text("end_date", "Exclusive timestamp. Omit to freeze the current UTC instant.");
    public static final Option<String> PERIOD =
            text("period", "Native OHLCV interval identifier, required when OHLCV is selected.");
    public static final Option<String> ENVIRONMENT =
            Options.key("environment")
                    .stringType()
                    .defaultValue("production")
                    .withDescription(
                            "CoinAPI environment. The retired sandbox cannot be selected.");
    public static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription(
                            "History resources; an empty list selects OHLCV, trades, and quotes.");
    public static final Option<Integer> LIMIT =
            number("limit", 100, "Maximum native items per request, from 1 to 100000.");
    public static final Option<Integer> SLICE_SECONDS =
            number("max_slice_seconds", 86400, "Maximum initial history slice width, in seconds.");
    public static final Option<Integer> MAX_WINDOWS =
            number("max_windows_per_scan", 10000, "Maximum logical window responses in one scan.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connect timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for one HTTPS attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number(
                    "operation_timeout_ms",
                    120000,
                    "Deadline across retries and waits of one read.");
    public static final Option<Integer> INTERVAL =
            number("request_interval_ms", 0, "Minimum milliseconds between HTTPS attempts.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Maximum additional attempts for a failed read.");
    public static final Option<Integer> RETRY_DELAY =
            number(
                    "max_retry_delay_ms",
                    60000,
                    "Maximum accepted provider delay or local backoff.");
    public static final Option<Integer> BODY_LIMIT =
            number(
                    "max_response_bytes",
                    8388608,
                    "Maximum response bytes before and after decompression.");
    public static final Option<String> CERTIFICATE =
            text(
                    "tls_trust_certificate",
                    "Optional source-local PEM or base64 DER X.509 trust anchor.");

    private CoinApiSourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(TOKEN, SYMBOL, START)
                .optional(
                        END,
                        PERIOD,
                        ENVIRONMENT,
                        RESOURCES,
                        LIMIT,
                        SLICE_SECONDS,
                        MAX_WINDOWS,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        INTERVAL,
                        RETRIES,
                        RETRY_DELAY,
                        BODY_LIMIT,
                        CERTIFICATE)
                .build();
    }

    private static Option<String> text(String name, String description) {
        return Options.key(name).stringType().noDefaultValue().withDescription(description);
    }

    private static Option<Integer> number(String name, int value, String description) {
        return Options.key(name).intType().defaultValue(value).withDescription(description);
    }
}
