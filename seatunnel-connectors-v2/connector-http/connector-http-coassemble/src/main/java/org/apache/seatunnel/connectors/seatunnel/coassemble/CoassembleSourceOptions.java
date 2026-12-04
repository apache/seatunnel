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
package org.apache.seatunnel.connectors.seatunnel.coassemble;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines the Coassemble resource, authentication and bounded HTTP options.
 *
 * <p>The complete authorization value uses SeaTunnel's masked token option.
 */
public final class CoassembleSourceOptions {
    public static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Complete Coassemble Authorization value, including the COASSEMBLE prefix.");
    public static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription(
                            "Selected resources: courses and trackings. An empty list selects both.");
    public static final Option<Boolean> INCLUDE_DELETED =
            Options.key("include_deleted")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Include soft-deleted courses during parent discovery and course reads.");
    public static final Option<Integer> PAGE_SIZE =
            number("page_size", 100, "Records requested per page, from 1 to 100.");
    public static final Option<Integer> MAX_PAGES =
            number(
                    "max_pages_per_collection",
                    10000,
                    "Page requests per collection or course, including its terminal page.");
    public static final Option<Integer> MAX_SCAN_PAGES =
            number(
                    "max_pages_per_scan",
                    100000,
                    "Maximum confirmed pages across course and tracking reads.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connect timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for one HTTPS attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number(
                    "operation_timeout_ms",
                    120000,
                    "Deadline across retries and waits for one page.");
    public static final Option<Integer> INTERVAL =
            number("request_interval_ms", 650, "Minimum milliseconds between HTTPS attempts.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Maximum additional attempts for a failed read.");
    public static final Option<Integer> RETRY_DELAY =
            number("max_retry_delay_ms", 60000, "Maximum accepted server retry delay or backoff.");
    public static final Option<Integer> BODY_LIMIT =
            number("max_response_bytes", 8388608, "Maximum bytes before and after decompression.");
    public static final Option<String> CERTIFICATE =
            Options.key("tls_trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional source-local PEM or base64 DER X.509 trust anchor.");

    private CoassembleSourceOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(TOKEN)
                .optional(
                        RESOURCES,
                        INCLUDE_DELETED,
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

    private static Option<Integer> number(String name, int value, String description) {
        return Options.key(name).intType().defaultValue(value).withDescription(description);
    }
}
