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
package org.apache.seatunnel.connectors.seatunnel.dixa;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

/**
 * Defines the native Dixa conversation export time bounds and request limits.
 *
 * <p>The masked token is sent only to the fixed export origin.
 */
public final class DixaSourceOptions {
    public static final Option<String> TOKEN =
            text("token", "Dixa API token authorized for exports.");
    public static final Option<String> START_DATE =
            text("start_date", "Inclusive UTC date or ISO timestamp with millisecond precision.");
    public static final Option<String> END_DATE =
            text(
                    "end_date",
                    "Exclusive UTC date or ISO timestamp. The default freezes the current UTC midnight.");
    public static final Option<Integer> BATCH_SIZE =
            number("batch_size", 31, "Maximum nominal window size in days, from 1 to 31.");
    public static final Option<Integer> MAX_BYTES =
            number(
                    "max_response_bytes",
                    16777216,
                    "Independent wire and decoded byte limits per response.");
    public static final Option<Integer> MAX_RECORDS =
            number("max_records_per_window", 100000, "Maximum native array records per response.");
    public static final Option<Integer> MAX_WINDOWS =
            number("max_windows", 10000, "Maximum completed or split window requests per scan.");
    public static final Option<Integer> MIN_INTERVAL =
            number(
                    "min_request_interval_ms",
                    6000,
                    "Minimum interval between request starts in this job.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connection timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for one HTTP attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number(
                    "operation_timeout_ms",
                    120000,
                    "Deadline for one window read including retries.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Additional attempts after recognized retryable reads.");
    public static final Option<Integer> RETRY_DELAY =
            number("max_retry_delay_ms", 60000, "Maximum accepted throttle delay.");
    public static final Option<String> TRUST =
            text(
                    "tls_trust_certificate",
                    "Optional source-local PEM or base64 DER X.509 trust anchor.");

    private DixaSourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(TOKEN, START_DATE)
                .optional(
                        END_DATE,
                        BATCH_SIZE,
                        MAX_BYTES,
                        MAX_RECORDS,
                        MAX_WINDOWS,
                        MIN_INTERVAL,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        RETRIES,
                        RETRY_DELAY,
                        TRUST)
                .build();
    }

    private static Option<String> text(String key, String description) {
        return Options.key(key).stringType().noDefaultValue().withDescription(description);
    }

    private static Option<Integer> number(String key, int defaultValue, String description) {
        return Options.key(key).intType().defaultValue(defaultValue).withDescription(description);
    }
}
