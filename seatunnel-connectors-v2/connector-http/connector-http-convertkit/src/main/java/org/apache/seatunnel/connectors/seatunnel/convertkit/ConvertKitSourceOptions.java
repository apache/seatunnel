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
package org.apache.seatunnel.connectors.seatunnel.convertkit;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines Kit API authentication, resource selection, paging, and HTTPS options.
 *
 * <p>The direct credential uses SeaTunnel's masked token option.
 */
public final class ConvertKitSourceOptions {
    public static final Option<String> AUTH_TYPE =
            Options.key("auth_type")
                    .stringType()
                    .defaultValue("api_key")
                    .withDescription(
                            "Choose api_key for a Kit V4 key or oauth for a Kit bearer token.");
    public static final Option<String> TOKEN =
            text("token", "Kit V4 API key or OAuth access token, selected by auth_type.");
    public static final Option<String> TOKEN_FILE =
            text(
                    "token_file",
                    "Absolute read-only path to an externally rotated OAuth access token.");
    public static final Option<String> ACCOUNT_ID =
            text("account_id", "Expected authenticated Kit account ID. Required with token_file.");
    public static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription(
                            "Selected Kit resources. Empty selects all thirteen resources.");
    public static final Option<String> START =
            text(
                    "start_date",
                    "Optional provider start filter for subscriber changes, yyyy-MM-dd.");
    public static final Option<String> END =
            text("end_date", "Optional provider end filter for subscriber changes, yyyy-MM-dd.");
    public static final Option<Integer> PAGE_SIZE =
            number("page_size", 500, "Requested page size for list calls. The maximum is 1000.");
    public static final Option<Integer> MAX_PAGES =
            number("max_pages_per_collection", 10000, "Maximum confirmed pages per cursor chain.");
    public static final Option<Integer> SCAN_PAGES =
            number("max_pages_per_scan", 100000, "Maximum confirmed data pages across the scan.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connect timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for one HTTPS attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number(
                    "operation_timeout_ms",
                    180000,
                    "Deadline across a read, credential checks and retries.");
    public static final Option<Integer> INTERVAL =
            number("request_interval_ms", 550, "Minimum milliseconds between HTTPS attempts.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Maximum additional attempts for a transient read failure.");
    public static final Option<Integer> RETRY_DELAY =
            number(
                    "max_retry_delay_ms",
                    120000,
                    "Maximum accepted throttle delay or local backoff.");
    public static final Option<Integer> BODY_LIMIT =
            number("max_response_bytes", 8388608, "Maximum bytes before and after decompression.");
    public static final Option<String> CERTIFICATE =
            text(
                    "tls_trust_certificate",
                    "Optional source-local PEM or base64 DER X.509 trust anchor.");

    private ConvertKitSourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .exclusive(TOKEN, TOKEN_FILE)
                .optional(
                        AUTH_TYPE,
                        ACCOUNT_ID,
                        RESOURCES,
                        START,
                        END,
                        PAGE_SIZE,
                        MAX_PAGES,
                        SCAN_PAGES,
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
