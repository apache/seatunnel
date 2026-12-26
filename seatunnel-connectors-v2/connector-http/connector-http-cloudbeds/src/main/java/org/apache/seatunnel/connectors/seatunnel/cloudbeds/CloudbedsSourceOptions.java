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
package org.apache.seatunnel.connectors.seatunnel.cloudbeds;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/** Configuration options and validation rule advertised by the CloudbedsSource factory. */
final class CloudbedsSourceOptions {
    static final Option<String> ACCESS_KEY =
            Options.key("access_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Bearer API credential for Cloudbeds API v1.2 reads.");

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Accounting OAuth access token with read:payment permission.");

    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Cloudbeds resources to read.");

    static final Option<List<String>> PROPERTIES =
            Options.key("property_ids")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Optional ordered property IDs. Required for transactions.");

    static final Option<Boolean> GUEST_CURSOR =
            Options.key("guest_use_cursor")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Use native guest ID pagination where the property supports it.");

    static final Option<String> BLOCK_START =
            Options.key("room_block_start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive first local calendar date for room blocks.");

    static final Option<String> BLOCK_END =
            Options.key("room_block_end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive last local calendar date for room blocks.");

    static final Option<String> TRANSACTION_START =
            Options.key("transaction_start")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive RFC 3339 timestamp for posted transactions.");

    static final Option<String> TRANSACTION_END =
            Options.key("transaction_end")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Exclusive RFC 3339 timestamp for posted transactions.");

    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(20)
                    .withDescription("Requested page size for legacy paginated resources.");

    static final Option<Integer> TRANSACTION_LIMIT =
            Options.key("transaction_limit")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Requested posted transactions per accounting page.");

    static final Option<Integer> MAX_REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum committed provider responses per scan.");

    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "Maximum HTTP attempts per read page including the initial one.");

    static final Option<Integer> INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Worker-local delay after each completed HTTP attempt.");

    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Page deadline including request spacing, retries, and decoding.");

    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded response bytes per page.");

    static final Option<String> TRUST_CERTIFICATE =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional worker-local X.509 PEM file for the fixed API hostname.");

    static OptionRule rules() {
        return OptionRule.builder()
                .required(RESOURCES)
                .optional(
                        ACCESS_KEY,
                        TOKEN,
                        PROPERTIES,
                        GUEST_CURSOR,
                        BLOCK_START,
                        BLOCK_END,
                        TRANSACTION_START,
                        TRANSACTION_END,
                        PAGE_SIZE,
                        TRANSACTION_LIMIT,
                        MAX_REQUESTS,
                        MAX_ATTEMPTS,
                        INTERVAL,
                        TIMEOUT,
                        MAX_BYTES,
                        TRUST_CERTIFICATE)
                .build();
    }

    private CloudbedsSourceOptions() {}
}
