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

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines the CoinMarketCap Pro API resource, query, paging and transport options.
 *
 * <p>The API key uses SeaTunnel's masked token option.
 */
public final class CoinMarketCapSourceOptions {
    public static final Option<String> TOKEN =
            text("token", "CoinMarketCap Pro key sent in the X-CMC_PRO_API_KEY header.");
    public static final Option<String> DATA_TYPE =
            Options.key("data_type")
                    .stringType()
                    .defaultValue("latest")
                    .withDescription("Market data mode: latest or historical.");
    public static final Option<List<String>> RESOURCES =
            list(
                    "resources",
                    "Selected categories, listing, quotes, fiat and exchange. Empty implies all.");
    public static final Option<List<String>> SYMBOLS =
            list("symbols", "Quote lookup symbols. Provide at least one if quotes is selected.");
    public static final Option<List<String>> CONVERT_SYMBOLS =
            list(
                    "convert_symbols",
                    "Up to three output currency symbols. Empty uses the API default.");
    public static final Option<String> SNAPSHOT_DATE =
            text("snapshot_date", "Completed UTC date, required for historical listings.");
    public static final Option<String> QUOTES_START =
            text(
                    "quotes_time_start",
                    "Optional ISO timestamp starting historical quote calculation.");
    public static final Option<String> QUOTES_END =
            text("quotes_time_end", "Historical quote end. Omit to freeze the scan start instant.");
    public static final Option<Integer> QUOTES_COUNT =
            number(
                    "quotes_count",
                    10,
                    "Requested interval count for each historical quote result.");
    public static final Option<String> QUOTES_INTERVAL =
            Options.key("quotes_interval")
                    .stringType()
                    .defaultValue("5m")
                    .withDescription(
                            "Provider calendar or relative interval for historical quotes.");
    public static final Option<Integer> PAGE_SIZE =
            number(
                    "page_size",
                    100,
                    "Requested records per offset page. Latest listings are capped at 100.");
    public static final Option<Integer> MAX_PAGES =
            number("max_pages_per_collection", 10000, "Maximum confirmed pages per collection.");
    public static final Option<Integer> MAX_SCAN_PAGES =
            number(
                    "max_pages_per_scan",
                    100000,
                    "Maximum confirmed responses across all collections.");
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
            number("max_response_bytes", 8388608, "Maximum bytes before and after decompression.");
    public static final Option<String> CERTIFICATE =
            text(
                    "tls_trust_certificate",
                    "Optional source-local PEM or base64 DER X.509 trust anchor.");

    private CoinMarketCapSourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(TOKEN)
                .optional(
                        DATA_TYPE,
                        RESOURCES,
                        SYMBOLS,
                        CONVERT_SYMBOLS,
                        SNAPSHOT_DATE,
                        QUOTES_START,
                        QUOTES_END,
                        QUOTES_COUNT,
                        QUOTES_INTERVAL,
                        PAGE_SIZE,
                        MAX_PAGES,
                        MAX_SCAN_PAGES,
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

    private static Option<List<String>> list(String name, String description) {
        return Options.key(name).listType().defaultValue(List.of()).withDescription(description);
    }

    private static Option<Integer> number(String name, int value, String description) {
        return Options.key(name).intType().defaultValue(value).withDescription(description);
    }
}
