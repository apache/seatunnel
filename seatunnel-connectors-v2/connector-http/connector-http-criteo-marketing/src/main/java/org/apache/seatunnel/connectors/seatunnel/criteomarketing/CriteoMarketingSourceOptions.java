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
package org.apache.seatunnel.connectors.seatunnel.criteomarketing;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines Criteo Marketing resources, report filters, OAuth credentials, and HTTPS bounds.
 *
 * <p>The access key and client secret use SeaTunnel's existing sensitive option names.
 */
public final class CriteoMarketingSourceOptions {
    public static final Option<String> ACCESS_KEY = text("access_key", "Criteo OAuth client ID.");
    public static final Option<String> CLIENT_SECRET =
            text("client_secret", "Criteo OAuth client secret.");
    public static final Option<List<String>> RESOURCES =
            list(
                    "resources",
                    List.of("ad_spend_daily", "adsets"),
                    "Selected data resources in read order.");
    public static final Option<String> START =
            text("start_date", "Inclusive first UTC report day (yyyy-MM-dd).");
    public static final Option<String> END =
            text(
                    "end_date",
                    "Inclusive final UTC report day (yyyy-MM-dd). Defaults to the UTC day when a new scan begins.");
    public static final Option<String> CURRENCY =
            text("currency", "Uppercase ISO 4217 reporting currency.");
    public static final Option<List<String>> ADVERTISERS =
            list(
                    "advertiser_ids",
                    List.of(),
                    "Optional Criteo advertiser IDs. Empty selects all authorized advertisers.");
    public static final Option<List<String>> ADSETS =
            list(
                    "adset_ids",
                    List.of(),
                    "Optional Criteo ad set IDs. Empty selects all accessible ad sets.");
    public static final Option<Integer> WINDOW_DAYS =
            number(
                    "report_window_days",
                    4,
                    "Maximum number of inclusive UTC days in each report request, from 1 to 4.");
    public static final Option<Integer> ROW_LIMIT =
            number(
                    "max_rows_per_response",
                    100000,
                    "Bound on provider rows per response. Reports reaching this bound are narrowed before emission.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connection timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for one HTTPS attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number(
                    "operation_timeout_ms",
                    180000,
                    "Deadline across a logical read, credential checks, and retries.");
    public static final Option<Integer> INTERVAL =
            number(
                    "request_interval_ms",
                    1500,
                    "Minimum milliseconds between this reader's HTTPS attempts.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Maximum additional attempts for retryable operations.");
    public static final Option<Integer> RETRY_DELAY =
            number(
                    "max_retry_delay_ms",
                    120000,
                    "Maximum accepted provider throttle delay or local backoff.");
    public static final Option<Integer> BODY_LIMIT =
            number(
                    "max_response_bytes",
                    16777216,
                    "Maximum HTTPS response bytes before and after decompression.");
    public static final Option<String> CERTIFICATE =
            text(
                    "tls_trust_certificate",
                    "Optional source-local PEM or base64 DER X.509 trust anchor.");

    private CriteoMarketingSourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(ACCESS_KEY, CLIENT_SECRET)
                .optional(
                        RESOURCES,
                        START,
                        END,
                        CURRENCY,
                        ADVERTISERS,
                        ADSETS,
                        WINDOW_DAYS,
                        ROW_LIMIT,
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

    private static Option<List<String>> list(
            String name, List<String> defaultValue, String description) {
        return Options.key(name).listType().defaultValue(defaultValue).withDescription(description);
    }

    private static Option<Integer> number(String name, int defaultValue, String description) {
        return Options.key(name).intType().defaultValue(defaultValue).withDescription(description);
    }
}
