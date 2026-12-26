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
package org.apache.seatunnel.connectors.seatunnel.dwolla;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines Dwolla client credentials, resource windows and bounded reads.
 *
 * <p>The standard masked access and secret keys supply the application credentials.
 */
public final class DwollaSourceOptions {
    public static final Option<String> ACCESS_KEY =
            text("access_key", "Dwolla application key used for OAuth client credentials.");
    public static final Option<String> SECRET_KEY =
            text("secret_key", "Dwolla application secret used for OAuth client credentials.");
    public static final Option<String> ENVIRONMENT =
            Options.key("environment")
                    .stringType()
                    .defaultValue("production")
                    .withDescription("Dwolla production or sandbox API environment.");
    public static final Option<String> START_DATE =
            text(
                    "start_date",
                    "Inclusive created lower bound as an ISO 8601 timestamp with offset.");
    public static final Option<String> END_DATE =
            text(
                    "end_date",
                    "Exclusive created upper bound, defaulting to scan initialization time.");
    public static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(DwollaResource.names())
                    .withDescription("Nonempty ordered list of native Dwolla resources.");
    public static final Option<Integer> PAGE_SIZE =
            number("page_size", 25, "Requested page size for customers and events.");
    public static final Option<Integer> MAX_PAGES =
            number("max_pages_per_resource", 10000, "Maximum pages per resource or customer.");
    public static final Option<Integer> MAX_CUSTOMER_PARTITIONS =
            number(
                    "max_customer_partitions",
                    100000,
                    "Maximum customers traversed for funding sources.");
    public static final Option<Integer> MAX_ROWS =
            number("max_rows_per_response", 20000, "Maximum records in a single response.");
    public static final Option<Integer> MAX_BYTES =
            number("max_response_bytes", 16777216, "Maximum wire and decoded bytes per response.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connection timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for one request attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number("operation_timeout_ms", 120000, "Deadline for one read including retries.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Additional attempts for retryable reads.");
    public static final Option<Integer> RETRY_DELAY =
            number("max_retry_delay_ms", 60000, "Maximum accepted retry delay.");
    public static final Option<String> TRUST =
            text(
                    "tls_trust_certificate",
                    "Optional source-local PEM or base64 DER X.509 trust anchor.");

    private DwollaSourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(ACCESS_KEY, SECRET_KEY, START_DATE)
                .optional(
                        ENVIRONMENT,
                        END_DATE,
                        RESOURCES,
                        PAGE_SIZE,
                        MAX_PAGES,
                        MAX_CUSTOMER_PARTITIONS,
                        MAX_ROWS,
                        MAX_BYTES,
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
