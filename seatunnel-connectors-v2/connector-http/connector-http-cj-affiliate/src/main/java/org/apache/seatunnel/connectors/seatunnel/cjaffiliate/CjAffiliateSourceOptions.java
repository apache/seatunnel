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
package org.apache.seatunnel.connectors.seatunnel.cjaffiliate;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

/**
 * Defines the advertiser scope, bounded scan and HTTPS options for CJ Affiliate.
 *
 * <p>The bearer credential uses SeaTunnel's masked token option.
 */
public final class CjAffiliateSourceOptions {
    public static final Option<String> TOKEN = text("token", "CJ bearer token.");
    public static final Option<String> CID =
            text("cid", "Advertiser company ID, supplied as a decimal string.");
    public static final Option<String> START =
            text("start_date", "Inclusive posting timestamp with an explicit UTC offset.");
    public static final Option<String> END =
            text("end_date", "Exclusive posting timestamp. Omit to freeze the scan start time.");
    public static final Option<Integer> WINDOW_DAYS =
            number("window_days", 30, "Maximum size of a query window in UTC days.");
    public static final Option<Integer> MAX_WINDOW_PAGES =
            number("max_pages_per_window", 10000, "Maximum confirmed pages per posting window.");
    public static final Option<Integer> MAX_SCAN_PAGES =
            number("max_pages_per_scan", 100000, "Maximum confirmed pages per scan.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connect timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for one HTTPS attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number("operation_timeout_ms", 120000, "Deadline across one read and its retries.");
    public static final Option<Integer> INTERVAL =
            number("request_interval_ms", 1600, "Minimum milliseconds between HTTPS attempts.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Maximum additional attempts for a failed read.");
    public static final Option<Integer> RETRY_DELAY =
            number(
                    "max_retry_delay_ms",
                    60000,
                    "Maximum accepted provider delay or local backoff.");
    public static final Option<Integer> BODY_LIMIT =
            number("max_response_bytes", 16777216, "Maximum bytes before and after decompression.");
    public static final Option<String> CERTIFICATE =
            text(
                    "tls_trust_certificate",
                    "Optional source-local PEM or base64 DER X.509 trust anchor.");

    private CjAffiliateSourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(TOKEN, CID, START)
                .optional(
                        END,
                        WINDOW_DAYS,
                        MAX_WINDOW_PAGES,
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

    private static Option<Integer> number(String name, int value, String description) {
        return Options.key(name).intType().defaultValue(value).withDescription(description);
    }
}
